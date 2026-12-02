import duckdb

PRICES = "data/landing/prices/*.parquet"
ITEMS = "data/landing/lookups/lookup_item.parquet"
PREMISE = "data/landing/lookups/lookup_premise.parquet"

def rows_per_month():
    print("\n== Rows per month")
    query = f"""
        SELECT 
            strftime(date, '%Y-%m') AS month,
            COUNT(*) AS total_rows,
            MIN(date) AS first_day,
            MAX(date) AS last_day,
            COUNT(DISTINCT date) AS days_with_data,
            COUNT(*) // COUNT(DISTINCT date) AS avg_rows_per_day

        FROM '{PRICES}'
        GROUP BY month
        ORDER BY month
        
    """
    duckdb.sql(query).show()


def missing_dates():
    print("\n== Missing Dates")
    query = f"""
    
        WITH bounds AS (
            SELECT 
                MIN(date) AS first_day,
                MAX(date) AS last_day,

            FROM '{PRICES}'
        ),

        calendar AS (
            SELECT
                CAST(UNNEST(generate_series(first_day, last_day, INTERVAL 1 DAY)) AS DATE) AS day
            FROM bounds
        ),

        data_dates AS (
            SELECT DISTINCT date FROM '{PRICES}'
        )

        SELECT c.day AS missing_day
        FROM calendar AS c
        LEFT JOIN data_dates AS d 
        ON c.day = d.date
        WHERE d.date IS NULL
        ORDER BY c.day
    
    """
    duckdb.sql(query).show()

def nulls_and_bad_prices():
    print("\n== Nulls and bad prices ==")

    query = f"""
    
        SELECT 
            COUNT(*) AS total_rows,
            COUNT(*) - COUNT(date) AS null_date,
            COUNT(*) - COUNT(item_code) AS null_item_code,
            COUNT(*) - COUNT(premise_code) AS null_premise_code,
            COUNT(*) - COUNT(price) AS null_price,
            COUNT(*) FILTER (WHERE price <= 0) AS zero_or_negative_price,
            MIN(price) AS min_price,
            MAX(price) AS max_price

        FROM '{PRICES}'
    """
    duckdb.sql(query).show()

def price_outliers():
    print("\n== Price outliers (compared with each item's median) ==")
    
    query = f"""
        WITH item_median AS (
            SELECT 
                item_code, 
                MEDIAN(price) AS median_price
            FROM '{PRICES}'
            GROUP BY item_code
        ),
        ratios AS (
            SELECT 
                p.price / m.median_price AS times_median
            FROM '{PRICES}' AS p
            JOIN item_median AS m ON p.item_code = m.item_code
        )
        SELECT
            COUNT(*) FILTER (WHERE times_median > 10)   AS over_10x,
            COUNT(*) FILTER (WHERE times_median < 0.1)  AS under_0_1x,
            COUNT(*) FILTER (WHERE times_median > 10 OR times_median < 0.1) AS total_flagged
        FROM ratios
    """
    duckdb.sql(query).show()

def orphan_codes(code_column, lookup_file, label):
    print(f"\n== {label} codes in prices but missing from lookup ==")
    
    query = f"""
        WITH lookup AS (
            SELECT 
                DISTINCT {code_column} AS code
            FROM '{lookup_file}'
        ),
        price_codes AS (
            SELECT 
                DISTINCT {code_column} AS code
            FROM '{PRICES}'
        ),
        orphans AS (
            SELECT pc.code
            FROM price_codes AS pc
            LEFT JOIN lookup AS l ON pc.code = l.code
            WHERE l.code IS NULL
        )
        SELECT
            o.code AS {code_column},
            COUNT(*) AS price_rows,
            MIN(p.date) AS first_seen,
            MAX(p.date) AS last_seen
        FROM orphans AS o
        JOIN '{PRICES}' AS p ON p.{code_column} = o.code
        GROUP BY o.code
        ORDER BY price_rows DESC
    """
    duckdb.sql(query).show()

def main():
    rows_per_month()
    missing_dates()
    nulls_and_bad_prices()
    price_outliers()
    orphan_codes("item_code", ITEMS,"Item")
    orphan_codes("premise_code", PREMISE, "Premise")



if __name__ == "__main__":
    main()



