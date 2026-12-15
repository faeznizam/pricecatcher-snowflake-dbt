-- azure side (done in portal not sql)
-- 1. open AZURE_CONSENT_URL from DESC and accept
-- 2. container landing > Access Control (IAM) > Storage Blob > Data Reader > Snowflake app



USE ROLE ACCOUNTADMIN;

CREATE STORAGE INTEGRATION AZURE_PRICECATCHER_INT
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'AZURE'
    ENABLED = TRUE
    AZURE_TENANT_ID = '<your-azure-tenant-id>'
    STORAGE_ALLOWED_LOCATIONS = ('azure://stpricecatcherfaez.blob.core.windows.net/landing/');

DESC STORAGE INTEGRATION AZURE_PRICECATCHER_INT;

USE ROLE ACCOUNTADMIN;
DESC STORAGE INTEGRATION AZURE_PRICECATCHER_INT;

-- 1. let the loader role use the integration
USE ROLE ACCOUNTADMIN;
GRANT USAGE ON INTEGRATION AZURE_PRICECATCHER_INT TO ROLE PRICECATCHER_V2_LOADER;

-- 2. everything else as the loader
USE ROLE PRICECATCHER_V2_LOADER;
USE WAREHOUSE PRICECATCHER_V2_WH;
USE SCHEMA PRICECATCHER_V2.RAW;

CREATE STAGE AZURE_LANDING
    URL = 'azure://stpricecatcherfaez.blob.core.windows.net/landing/'
    STORAGE_INTEGRATION = AZURE_PRICECATCHER_INT
    FILE_FORMAT = PARQUET_FORMAT;

LIST @AZURE_LANDING;

SELECT $1:date, $1:premise_code, $1:item_code, $1:price
FROM @AZURE_LANDING/prices/
LIMIT 5;

SELECT COUNT(*) FROM @AZURE_LANDING/prices/;