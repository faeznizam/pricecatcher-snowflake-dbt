-- =====================================================================
-- alerts.sql: email alerting for the PriceCatcher pipeline (run in Snowsight)
--
-- Dead-man's switch: Snowflake checks every day at 10 AM MYT whether
-- RAW.PRICES was loaded in the last 26 hours. If not, it emails me.
-- It lives OUTSIDE the pipeline, so it also catches "nothing ran at all"
-- (GitHub outage, workflow disabled), which in-pipeline alerts can't see.
--
-- Before running: replace <your-snowflake-login-email> (3 places) with an
-- email that is VERIFIED on a user in this Snowflake account.
-- =====================================================================


-- 1. Email channel (account-level object, needs ACCOUNTADMIN)
USE ROLE ACCOUNTADMIN;

CREATE NOTIFICATION INTEGRATION IF NOT EXISTS PRICECATCHER_EMAIL_INT
    TYPE = EMAIL
    ENABLED = TRUE
    ALLOWED_RECIPIENTS = ('<your-snowflake-login-email>');   -- only this address can receive

-- one-off test: proves the channel works
CALL SYSTEM$SEND_EMAIL(
    'PRICECATCHER_EMAIL_INT',
    '<your-snowflake-login-email>',
    'PriceCatcher test: email channel works',
    'If you can read this, Snowflake can email you.'
);


-- 2. Permissions for the loader role to own and run the alert
GRANT USAGE ON INTEGRATION PRICECATCHER_EMAIL_INT TO ROLE PRICECATCHER_V2_LOADER;  -- may use the email channel
GRANT EXECUTE ALERT ON ACCOUNT TO ROLE PRICECATCHER_V2_LOADER;                     -- its alerts may run on a schedule

USE ROLE SYSADMIN;                                                                  -- owner of the RAW schema
GRANT CREATE ALERT ON SCHEMA PRICECATCHER_V2.RAW TO ROLE PRICECATCHER_V2_LOADER;   -- may create alerts in RAW


-- 3. The alert: email if RAW.PRICES was not loaded in the last 26 hours
--    pipeline runs 8 AM MYT; 26h = one day + 2h buffer, so one late run doesn't false-alarm
USE ROLE PRICECATCHER_V2_LOADER;
USE SCHEMA PRICECATCHER_V2.RAW;

CREATE OR REPLACE ALERT PRICES_NOT_LOADED_ALERT
    WAREHOUSE = PRICECATCHER_V2_WH
    SCHEDULE = 'USING CRON 0 2 * * * UTC'          -- 10 AM MYT daily, 2h after the pipeline
    IF (EXISTS (
        SELECT 1
        FROM PRICES
        HAVING MAX(LOADED_AT) < DATEADD(hour, -26, CURRENT_TIMESTAMP())
    ))
    THEN
        CALL SYSTEM$SEND_EMAIL(
            'PRICECATCHER_EMAIL_INT',
            '<your-snowflake-login-email>',
            'PriceCatcher ALERT: no load in 26 hours',
            'RAW.PRICES has not been loaded for over 26 hours. Check the GitHub Actions "Daily pipeline" runs.'
        );

ALTER ALERT PRICES_NOT_LOADED_ALERT RESUME;         -- alerts are created suspended


-- 4. Checks
SHOW ALERTS LIKE 'PRICES_NOT_LOADED_ALERT';         -- state = started, condition says "hour, -26"

-- would the alert fire right now? (should be FALSE when the pipeline is healthy)
SELECT MAX(LOADED_AT)                                         AS last_load,
       CURRENT_TIMESTAMP()                                    AS now,
       MAX(LOADED_AT) < DATEADD(hour, -26, CURRENT_TIMESTAMP()) AS would_fire
FROM PRICES;

-- run it once now, then look at the history (TRIGGERED = email sent, CONDITION_FALSE = all good)
EXECUTE ALERT PRICES_NOT_LOADED_ALERT;

SELECT name, state, scheduled_time, completed_time, sql_error_message
FROM TABLE(INFORMATION_SCHEMA.ALERT_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD(hour, -1, CURRENT_TIMESTAMP())))
ORDER BY scheduled_time DESC;


-- 5. Fire test (done 15 Dec 2026: email received within a minute)
--    Temporarily change -26 hours to -1 minute, EXECUTE ALERT, check email,
--    then change it back:
-- ALTER ALERT PRICES_NOT_LOADED_ALERT SUSPEND;
-- ALTER ALERT PRICES_NOT_LOADED_ALERT MODIFY CONDITION EXISTS (
--     SELECT 1 FROM PRICES HAVING MAX(LOADED_AT) < DATEADD(minute, -1, CURRENT_TIMESTAMP()));
-- ALTER ALERT PRICES_NOT_LOADED_ALERT RESUME;
-- EXECUTE ALERT PRICES_NOT_LOADED_ALERT;