-- mart dim_premises

-- query from staging
WITH premise AS (
    SELECT * FROM {{ref('stg_premises')}}
)

SELECT
    premise_code,
    premise_name,
    premise_address,
    COALESCE(premise_type, 'Unknown Type') AS premise_type,
    COALESCE(state, 'Unknown State') AS state,
    COALESCE(district, 'Unknown District') AS district

FROM premise 

