"""
load.py: load landing files from Azure Blob into Snowflake RAW.

Flow:   Azure Blob (container: landing) -> external stage @AZURE_LANDING -> COPY INTO RAW tables
Rule:   lookups are fully replaced every run; price files are reloaded only if they are
        one of the last 2 months (the source rewrites these) or missing from RAW (new file / backfill).
Login:  service user PRICECATCHER_V2_SVC with an RSA key pair (no password).
Config: settings live in .env, private key in snowflake_key.p8 (both never committed).
Run:    from the project root: python -m ingest.load
"""

import os                          # os.environ = Python's dictionary of settings

from dotenv import load_dotenv     # reads the .env file
import snowflake.connector         # official Snowflake driver for Python


# copy every line of .env into os.environ, e.g. os.environ["SNOWFLAKE_USER"] -> "PRICECATCHER_V2_SVC"
load_dotenv()

PRICE_PATH = "@AZURE_LANDING/prices/"     # price files in Azure, seen through the external stage
LOOKUP_PATH = "@AZURE_LANDING/lookups/"   # lookup files in Azure
RECENT_FILES = 2                          # current + previous month: the source still rewrites these


# ---------- connection ----------


def get_connection():
    """Log in to Snowflake with the key pair and return an open connection."""
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
        enable_server_session_keep_alive_auto_detection=False,  # fully log out on close (silences FutureWarning)
    )


def rows_loaded(cur):
    """Read the result of the COPY that just ran and return how many rows it loaded."""
    # COPY returns one row per file: (file, status, rows_parsed, rows_loaded, ...)
    return sum(row[3] for row in cur.fetchall())


# ---------- lookups (full replace every run) ----------


def copy_lookup_item(cur):
    """COPY lookup_item.parquet from Azure into RAW.LOOKUP_ITEM. Returns rows loaded."""
    cur.execute(f"""
        COPY INTO LOOKUP_ITEM (
            ITEM_CODE,
            ITEM,
            UNIT,
            ITEM_GROUP,
            ITEM_CATEGORY,
            SOURCE_FILE
        )
        FROM (
            SELECT
                $1:item_code::NUMBER,
                $1:item::VARCHAR,
                $1:unit::VARCHAR,
                $1:item_group::VARCHAR,
                $1:item_category::VARCHAR,
                METADATA$FILENAME
            FROM {LOOKUP_PATH}
        )
        FILES = ('lookup_item.parquet')
        FILE_FORMAT = (FORMAT_NAME = 'PARQUET_FORMAT')
        ON_ERROR = ABORT_STATEMENT
        FORCE = TRUE
    """)
    return rows_loaded(cur)


def copy_lookup_premise(cur):
    """COPY lookup_premise.parquet from Azure into RAW.LOOKUP_PREMISE. Returns rows loaded."""
    cur.execute(f"""
        COPY INTO LOOKUP_PREMISE (
            PREMISE_CODE,
            PREMISE,
            ADDRESS,
            PREMISE_TYPE,
            STATE,
            DISTRICT,
            SOURCE_FILE
        )
        FROM (
            SELECT
                $1:premise_code::NUMBER,
                $1:premise::VARCHAR,
                $1:address::VARCHAR,
                $1:premise_type::VARCHAR,
                $1:state::VARCHAR,
                $1:district::VARCHAR,
                METADATA$FILENAME
            FROM {LOOKUP_PATH}
        )
        FILES = ('lookup_premise.parquet')
        FILE_FORMAT = (FORMAT_NAME = 'PARQUET_FORMAT')
        ON_ERROR = ABORT_STATEMENT
        FORCE = TRUE
    """)
    return rows_loaded(cur)


def reload_lookups(cur):
    """Replace both lookup tables in one transaction: all or nothing."""
    try:
        cur.execute("BEGIN")

        cur.execute("DELETE FROM LOOKUP_ITEM")
        print(f"lookup_item: loaded {copy_lookup_item(cur):,} rows")

        cur.execute("DELETE FROM LOOKUP_PREMISE")
        print(f"lookup_premise: loaded {copy_lookup_premise(cur):,} rows")

        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")   # undo both deletes, so the old lookups stay
        raise


# ---------- prices (last 2 months + anything missing) ----------


def stage_files(cur):
    """Return the price file names that exist in Azure, oldest first."""
    # LIST returns one row per file: (full azure://... path, size, md5, last_modified)
    cur.execute(f"LIST {PRICE_PATH}")
    file_list = cur.fetchall()

    file_names = []
    for row in file_list:
        full_path = row[0]                       # 'azure://.../landing/prices/pricecatcher_2026-05.parquet'
        file_name = full_path.split("/")[-1]     # 'pricecatcher_2026-05.parquet'

        if file_name.endswith(".parquet"):       # ignore anything that is not a data file
            file_names.append(file_name)

    # names use YYYY-MM, so alphabetical order = date order
    return sorted(file_names)


def loaded_files(cur):
    """Return the price file names already loaded in RAW (same format as stage_files)."""
    # SOURCE_FILE is the lineage column, e.g. 'prices/pricecatcher_2026-05.parquet'
    cur.execute("SELECT DISTINCT SOURCE_FILE FROM PRICES")
    files_in_snowflake = cur.fetchall()

    file_names = set()                           # a set: we only ask "is it in there?"
    for row in files_in_snowflake:
        source_file = row[0]
        file_name = source_file.split("/")[-1]   # drop the 'prices/' folder
        file_names.add(file_name)

    return file_names


def copy_price(cur, file_name):
    """COPY one price file from Azure into RAW.PRICES. Returns rows loaded."""
    cur.execute(f"""
        COPY INTO PRICES (
            DATE,
            PREMISE_CODE,
            ITEM_CODE,
            PRICE,
            SOURCE_FILE
        )
        FROM (
            SELECT
                $1:date::DATE,
                $1:premise_code::NUMBER,
                $1:item_code::NUMBER,
                $1:price::FLOAT,
                METADATA$FILENAME
            FROM {PRICE_PATH}
        )
        FILES = ('{file_name}')
        FILE_FORMAT = (FORMAT_NAME = 'PARQUET_FORMAT')
        ON_ERROR = ABORT_STATEMENT
        FORCE = TRUE
    """)
    return rows_loaded(cur)


def reload_price_file(cur, file_name):
    """Reload one price file: delete its rows, then COPY it again, in one transaction."""
    try:
        cur.execute("BEGIN")

        # %s = the driver fills in the value safely (no string building)
        cur.execute(
            "DELETE FROM PRICES WHERE SOURCE_FILE = %s",
            (f"prices/{file_name}",),
        )
        deleted = cur.fetchone()[0]

        loaded = copy_price(cur, file_name)
        cur.execute("COMMIT")

        print(f"{file_name}: deleted {deleted:,}, loaded {loaded:,}")
    except Exception:
        cur.execute("ROLLBACK")   # the old rows come back, so the month is never left empty
        raise


def load_all_prices(cur):
    """Reload the last 2 months and any file missing from RAW; skip closed months already loaded."""
    azure_files = stage_files(cur)         # what exists
    snowflake_files = loaded_files(cur)    # what is already loaded

    for file_name in azure_files:
        is_recent = file_name in azure_files[-RECENT_FILES:]
        is_missing = file_name not in snowflake_files

        if is_recent or is_missing:
            reload_price_file(cur, file_name)
        else:
            print(f"{file_name}: closed month, already in RAW. skip")


# ---------- entry point ----------


def main():
    """Log in, reload lookups, then prices. Always log out, even if a step fails."""
    conn = get_connection()     # open the session (log in)
    try:
        cur = conn.cursor()     # cursor = sends SQL to Snowflake and holds the results

        # smoke test: confirm we are the right user, role, database, schema
        cur.execute("SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA()")
        print(cur.fetchone())

        reload_lookups(cur)
        load_all_prices(cur)
    finally:
        conn.close()            # log out, whether the load worked or failed


if __name__ == "__main__":
    main()
