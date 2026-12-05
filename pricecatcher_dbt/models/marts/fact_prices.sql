-- mart fact prices

-- query from staging
WITH prices AS (
    SELECT * FROM {{ref('stg_prices')}}
),


-- get data from item table
items AS (
    SELECT * FROM {{ref('dim_items')}}

), 

-- get median price for each item
get_median_price AS (
    SELECT 
        item_code,
        median(price) as median_price

    FROM prices
    GROUP BY item_code
),


results AS (
    SELECT 
        p.price_date AS price_date,
        p.premise_code AS premise_code,
        p.item_code AS source_item_code, 
        COALESCE(i.item_code, -1) AS item_code,
        p.price AS price,
        mp.median_price,
        CASE
            WHEN p.price > mp.median_price * 10 THEN true
            WHEN p.price < mp.median_price * 0.1 THEN true
            ELSE false
        END AS is_outlier

    FROM prices AS p 
    LEFT JOIN get_median_price AS mp ON p.item_code = mp.item_code
    LEFT JOIN items AS i ON p.item_code = i.item_code

)

SELECT * FROM results

