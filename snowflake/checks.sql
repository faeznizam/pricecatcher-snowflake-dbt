/* PURPOSE: verify setup.sql worked. Read-only, safe to run anytime.
   Run with Run All, or ▶ one statement at a time. */

USE ROLE ACCOUNTADMIN;

-- 1. warehouse exists, XSMALL, suspended, monitor attached (RESOURCE_MONITOR column)
SHOW WAREHOUSES LIKE 'PRICECATCHER_V2_WH';

-- 2. monitor exists with 10 credit quota
SHOW RESOURCE MONITORS LIKE 'PRICECATCHER_V2_MONITOR';

-- 3. RAW schema exists
SHOW SCHEMAS IN DATABASE PRICECATCHER_V2;

-- 4. loader role has its 7 grants
SHOW GRANTS TO ROLE PRICECATCHER_V2_LOADER;

-- 5. service user has the role, and RSA_PUBLIC_KEY_FP is filled in
SHOW GRANTS TO USER PRICECATCHER_V2_SVC;
DESC USER PRICECATCHER_V2_SVC;

-- 6. stage and file format exist in RAW
SHOW STAGES IN SCHEMA PRICECATCHER_V2.RAW;
SHOW FILE FORMATS IN SCHEMA PRICECATCHER_V2.RAW;

-- 7. RAW tables exist (owner should be PRICECATCHER_V2_LOADER, rows 0)
SHOW TABLES IN SCHEMA PRICECATCHER_V2.RAW;
DESC TABLE PRICECATCHER_V2.RAW.PRICES;

-- 8. check if file from laptop reach snowflake
LIST @PRICECATCHER_v2.RAW.LANDING;

USE WAREHOUSE PRICECATCHER_V2_WH;
SELECT 
    $1 
FROM @PRICECATCHER_V2.RAW.LANDING/prices/(FILE_FORMAT => 'PRICECATCHER_V2.RAW.PARQUET_FORMAT')
LIMIT 5;

-- check data copy from landing to raw prices table
SELECT * FROM PRICECATCHER_V2.RAW.PRICES
LIMIT 10;

SELECT
    SOURCE_FILE,
    COUNT(*) AS COUNTROWS,
    MIN(DATE),
    MAX(DATE),
    MIN(LOADED_AT)
FROM PRICECATCHER_V2.RAW.PRICES
GROUP BY SOURCE_FILE;

-- Check transformer dbt
SHOW GRANTS TO ROLE PRICECATCHER_V2_TRANSFORMER;

-- check dbt stg_prices
SELECT * FROM PRICECATCHER_V2.DBT_DEV.STG_PRICES LIMIT 10;
SELECT COUNT(*) FROM PRICECATCHER_v2.DBT_DEV.STG_PRICES;



-- test dbt stg_lookup_item and stg_lookup_premise
SELECT * FROM PRICECATCHER_V2.DBT_DEV.STG_LOOKUP_ITEM LIMIT 10;
SELECT * FROM PRICECATCHER_V2.DBT_DEV.STG_LOOKUP_PREMISE LIMIT 10;

-- check for item name null in stg_items
SELECT * FROM PRICECATCHER_V2.DBT_DEV.STG_ITEMS WHERE item_name IS NULL;

-- check for price with item code with null name
SELECT * FROM PRICECATCHER_V2.DBT_DEV.STG_PRICES WHERE item_code = -1;

-- check outlier from fact prices
SELECT is_outlier, COUNT(*) AS outlier_rows FROM PRICECATCHER_V2.DBT_DEV.FACT_PRICES GROUP BY is_outlier;

-- get all tables
SELECT *
FROM PRICECATCHER_V2.DBT_DEV.FACT_PRICES as f
JOIN PRICECATCHER_V2.DBT_DEV.DIM_ITEMS as i ON f.item_code = i.item_code
JOIN PRICECATCHER_V2.DBT_DEV.DIM_PREMISES as p ON f.premise_code = p.premise_code;
