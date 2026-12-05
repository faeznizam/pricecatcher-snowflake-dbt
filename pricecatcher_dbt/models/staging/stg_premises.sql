WITH source AS (
    SELECT * FROM {{source('raw', 'lookup_premise')}}
)

SELECT
    premise_code,
    premise AS premise_name,
    address AS premise_address,
    premise_type,
    state, 
    district,
    source_file,
    loaded_at
FROM source