WITH source AS (
    SELECT * FROM {{source('raw', 'lookup_item')}}
)

SELECT 
    item_code,
    item AS item_name,
    unit,
    item_group,
    item_category,
    source_file,
    loaded_at
FROM source