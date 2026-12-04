/* 
1. PURPOSE: one-time Snowflake setup for the PriceCatcher pipeline.
2. HOW TO RUN: Snowsight > Workspaces > this file > Run All (Ctrl+Shift+Enter).
3. SAFE TO RE-RUN: every CREATE uses IF NOT EXISTS (idempotent).
4. ROLES: ACCOUNTADMIN = boss of everything, SECURITYADMIN = users and roles,
    SYSADMIN = warehouses and databases. Whoever creates an object owns it. 

*/

-- 1. create warehouse
-- warehouse = compute only. Storage is billed separately.
-- sizes: XSMALL 1 credit/hr, SMALL 2, MEDIUM 4, LARGE 8 (each size doubles)
-- bigger query? scale UP (size). More users at once? scale OUT (multi-cluster)
USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS
PRICECATCHER_V2_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;

-- 2. create resource monitor
-- ACCOUNTADMIN because a resource monitor is an account-level object
-- ALTER attaches the monitor to the warehouse (creating it alone does nothing)
-- SUSPEND lets running queries finish. SUSPEND_IMMEDIATE kills them.
USE ROLE ACCOUNTADMIN;

CREATE RESOURCE MONITOR IF NOT EXISTS
PRICECATCHER_V2_MONITOR
    WITH CREDIT_QUOTA = 10 -- credit allowed per month
    FREQUENCY = MONTHLY
    START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 80 PERCENT DO NOTIFY
        ON 100 PERCENT DO SUSPEND;

-- we set so the monitor will monitor the warehouse we want
ALTER WAREHOUSE PRICECATCHER_V2_WH SET
RESOURCE_MONITOR = PRICECATCHER_V2_MONITOR;


-- 3. Create database and schema
-- SYSADMIN creates it so SYSADMIN owns it (not ACCOUNTADMIN)
-- naming: DATABASE.SCHEMA.TABLE. RAW = bronze, data exactly as received.
-- dbt will create STAGING and MARTS schemas later (that's why the loader gets CREATE SCHEMA)
USE ROLE SYSADMIN;
CREATE DATABASE IF NOT EXISTS PRICECATCHER_V2;
CREATE SCHEMA IF NOT EXISTS PRICECATCHER_V2.RAW;


-- 4. pipeline role and its permission
-- USAGE = door key: lets the role enter the warehouse/database/schema
-- CREATE TABLE/STAGE/FILE FORMAT = what the loader is allowed to build in RAW
-- grant LOADER to SYSADMIN so admins can see and manage what the loader creates
USE ROLE SECURITYADMIN;
CREATE ROLE IF NOT EXISTS PRICECATCHER_V2_LOADER;

GRANT USAGE ON WAREHOUSE PRICECATCHER_V2_WH TO ROLE PRICECATCHER_V2_LOADER;
GRANT USAGE ON DATABASE PRICECATCHER_V2 TO ROLE PRICECATCHER_V2_LOADER;
GRANT CREATE SCHEMA ON DATABASE PRICECATCHER_V2 TO ROLE PRICECATCHER_V2_LOADER;
GRANT USAGE, CREATE TABLE, CREATE STAGE, CREATE FILE FORMAT ON SCHEMA PRICECATCHER_V2.RAW TO ROLE PRICECATCHER_V2_LOADER;

GRANT ROLE PRICECATCHER_V2_LOADER TO ROLE SYSADMIN;


-- 5. service user for the pipeline
-- TYPE = SERVICE: robot user, no password, no MFA, logs in with key pair only
-- public key here is safe to commit. Private key snowflake_key.p8 NEVER goes to Git.
-- DEFAULT_ROLE only picks the role at login. GRANT ROLE is what actually gives it.
USE ROLE SECURITYADMIN;
CREATE USER IF NOT EXISTS PRICECATCHER_V2_SVC
    TYPE = SERVICE

    DEFAULT_ROLE = PRICECATCHER_V2_LOADER
    DEFAULT_WAREHOUSE = PRICECATCHER_V2_WH
    RSA_PUBLIC_KEY = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAsgA1A5t5w+GiN7YT+IN7x8foCAbK/UEFh1u7SyvAmQMDPYwftNt7MxFHf7G/uSLuTxjW7IdzyIQlNodMPwMo0JtBPWjcHHCwJwePDT1xczRPRvW3txwzXc+Hqvlk6Eixxr98DGZ6B2s2ucRyXC1QrI+9igkAuqxPT2hvVa5Aj03PrJGa8C/F5L6f1gdQCWtXfaApdi5JT8dF9lQgzhatWsZylkQOh4P9N4dHIzEwvR4sy9PNmYP+laUOX96dou9tbxs1aj/einhNhHVCMVsVDqX2q8Tnz3Vpkz9VqT9J4kPY1fh6LwzLzi6zfwcna7c3BzKOLXU3YWHi7SaWKvbvfQIDAQAB';

GRANT ROLE PRICECATCHER_V2_LOADER TO USER PRICECATCHER_V2_SVC; -- give permission to user


-- 6. File format and stage
-- run as LOADER so the loader owns its own landing area
-- internal stage = Snowflake stores the files. External stage = points to S3/Azure Blob.
-- plan for later: swap to an external stage on Azure Blob
USE ROLE PRICECATCHER_V2_LOADER;
USE SCHEMA PRICECATCHER_V2.RAW;

CREATE FILE FORMAT IF NOT EXISTS PARQUET_FORMAT
    TYPE = PARQUET; -- since our file in .parquet

CREATE STAGE IF NOT EXISTS LANDING
    FILE_FORMAT = PARQUET_FORMAT;
    
-- 7. create role to transform data 
/* dbt reads RAW and builds STAGING / MARTS. It can't write to RAW. */
USE ROLE SECURITYADMIN;
CREATE ROLE IF NOT EXISTS PRICECATCHER_V2_TRANSFORMER;

GRANT USAGE ON WAREHOUSE PRICECATCHER_V2_WH TO ROLE PRICECATCHER_V2_TRANSFORMER;
GRANT USAGE ON DATABASE PRICECATCHER_V2 TO ROLE PRICECATCHER_V2_TRANSFORMER;
GRANT CREATE SCHEMA ON DATABASE PRICECATCHER_V2 TO ROLE PRICECATCHER_V2_TRANSFORMER;  -- dbt makes its own schemas

GRANT USAGE ON SCHEMA PRICECATCHER_V2.RAW TO ROLE PRICECATCHER_V2_TRANSFORMER;
GRANT SELECT ON ALL TABLES IN SCHEMA PRICECATCHER_V2.RAW TO ROLE PRICECATCHER_V2_TRANSFORMER;     -- read today's tables
GRANT SELECT ON FUTURE TABLES IN SCHEMA PRICECATCHER_V2.RAW TO ROLE PRICECATCHER_V2_TRANSFORMER;  -- and any table added later

GRANT ROLE PRICECATCHER_V2_TRANSFORMER TO ROLE SYSADMIN;             -- admins can manage it
GRANT ROLE PRICECATCHER_V2_TRANSFORMER TO USER PRICECATCHER_V2_SVC;  -- same robot user, second role