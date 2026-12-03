"""
1.load.py: load landing files (data/landing) into Snowflake RAW.
2.Flow: laptop files -> PUT to stage @LANDING -> COPY INTO RAW tables
3.Login: service user PRICECATCHER_V2_SVC with RSA key pair (no password).
4.Settings live in .env (never committed). Private key snowflake_key.p8 (never committed).
5.Run from project root: python -m ingest.load
"""

from dotenv import load_dotenv     # reads the .env file
import os                          # os.environ = Python's dictionary of settings
import snowflake.connector         # official Snowflake driver for Python
from pathlib import Path 

# copy every line of .env into os.environ, e.g. os.environ["SNOWFLAKE_USER"] -> "PRICECATCHER_V2_SVC"
load_dotenv()


def get_connection():
    """Log in to Snowflake and return an open connection."""
    
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],                    
        user=os.environ["SNOWFLAKE_USER"],                          
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],  
        role=os.environ["SNOWFLAKE_ROLE"],                          
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],                
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],                      
        enable_server_session_keep_alive_auto_detection=False,      # fully log out on close (silences FutureWarning)
    )

def put_file(cur, local_path, stage_folder):
    # PUT upload file from laptop into snowflake stage
    # does not load any rows into table yet

    full_path = local_path.resolve()
    cur.execute(f"PUT 'file://{full_path}' @LANDING/{stage_folder}/ AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
    print(cur.fetchall())

def copy_price(cur, file_name):
    # load one stage prices file into RAW.PRICES

    query = f"""
        COPY INTO PRICES (
            DATE,
            PREMISE_CODE,
            ITEM_CODE,
            PRICE,
            SOURCE_FILE)
        
        FROM (
            SELECT
                $1:date::DATE,
                $1:premise_code::NUMBER,
                $1:item_code::NUMBER,
                $1:price::FLOAT,
                METADATA$FILENAME

            FROM @LANDING/prices/
        )
        FILES = ('{file_name}')
        FILE_FORMAT = (FORMAT_NAME = 'PARQUET_FORMAT')
        ON_ERROR = ABORT_STATEMENT
        FORCE = TRUE 
    """
    cur.execute(query)
    print(cur.fetchall())

def reload_price_file(cur, file_name):
    
    try:
        cur.execute("BEGIN")
        cur.execute(f"DELETE FROM PRICES WHERE SOURCE_FILE = 'prices/{file_name}'")
        print(f"deleted {cur.fetchone()[0]} rows")

        copy_price(cur, file_name)
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise

def load_all_prices(cur):
    # PUT + idempotent reload every price file

    folder = Path("data/landing/prices")
    for local_path in sorted(folder.glob("*.parquet")):
        put_file(cur, local_path, "prices")
        reload_price_file(cur, local_path.name)

def copy_lookup_item(cur):
    # load item lookup from the stage into RAW.lookup_item

    query = """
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
            FROM @LANDING/lookups/
        )

        FILES = ('lookup_item.parquet')
        FILE_FORMAT = (FORMAT_NAME = 'PARQUET_FORMAT')
        ON_ERROR = ABORT_STATEMENT
        FORCE = TRUE

    """
    cur.execute(query)
    print(cur.fetchall())


def copy_lookup_premise(cur):
    # load premise lookup from the stage into RAW.LOOKUP_PREMISE

    query = """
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
            FROM @LANDING/lookups/
        )

        FILES = ('lookup_premise.parquet')
        FILE_FORMAT = (FORMAT_NAME = 'PARQUET_FORMAT')
        ON_ERROR = ABORT_STATEMENT
        FORCE = TRUE
    """
    cur.execute(query)
    print(cur.fetchall())

def reload_lookups(cur):
    # replace both lookup tables in one transaction

    # upload both table to stage
    put_file(cur, Path("data/landing/lookups/lookup_item.parquet"), "lookups")
    put_file(cur, Path("data/landing/lookups/lookup_premise.parquet"), "lookups")

    # replace both table. 
    try:
        cur.execute("BEGIN")
        cur.execute("DELETE FROM LOOKUP_ITEM")
        copy_lookup_item(cur)
        
        cur.execute("DELETE FROM LOOKUP_PREMISE")
        copy_lookup_premise(cur)
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise


def main():

    conn = get_connection()   # open the session (log in)
    cur = conn.cursor()       # cursor = sends SQL to Snowflake and holds the results

    # smoke test: confirm we are the right user, role, database, schema
    cur.execute(
        "SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA()"
    )
    # fetchone() = next row as a tuple; fetchall() = all rows as a list of tuples
    print(cur.fetchone())

    reload_lookups(cur)
    load_all_prices(cur)

    conn.close()              # log out so the session does not stay open



if __name__ == "__main__":
    main()