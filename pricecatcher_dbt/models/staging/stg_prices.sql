-- staging: one clean version of RAW.PRICES. rename, cast, nothing else.

WITH source AS (
    SELECT * FROM {{ source('raw', 'prices')}}

)

SELECT 
    date as price_date,
    premise_code,
    item_code,
    cast(price as decimal(10,2)) as price, --make sure its 2 decimal places
    source_file,
    loaded_at

FROM source