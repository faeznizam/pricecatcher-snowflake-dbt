-- mart dim items

-- query from staging
WITH items AS (
    SELECT * FROM {{ref('stg_items')}}
)


SELECT
    item_code,
    CASE
        WHEN item_code = -1 
        THEN 'Unknown item'
        ELSE item_name
    END AS item_name,
    COALESCE(unit, 'Unknown') AS unit, 
    COALESCE(item_group, 'Unknown') AS item_group,
    COALESCE(item_category, 'Unknown') AS item_category
    
FROM items