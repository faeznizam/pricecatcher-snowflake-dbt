-- mart fact prices

{{
    config(
        materialized = 'incremental' ,
        unique_key = ['price_date', 'premise_code', 'source_item_code']
    )
}}

-- query from staging
WITH prices AS (
    SELECT * FROM {{ref('stg_prices')}}

    {% if is_incremental() %}
    WHERE price_date >= DATE_TRUNC('month', DATEADD(month, -1, (SELECT MAX(price_date) FROM {{this}})))
    {% endif %}
),


-- get data from item table
items AS (
    SELECT * FROM {{ref('dim_items')}}

), 

-- get median price and no of shops for each item per month
get_median_price AS (
    SELECT 
        item_code,
        COUNT(DISTINCT premise_code) as premise_count,
        DATE_TRUNC('month', price_date) as price_month,
        median(price) as median_price

    FROM prices
    GROUP BY item_code, DATE_TRUNC('month', price_date)
),


results AS (
    SELECT 
        p.price_date AS price_date,
        p.premise_code AS premise_code,
        p.item_code AS source_item_code, 
        COALESCE(i.item_code, -1) AS item_code,
        p.price AS price,
        mp.median_price,
        mp.premise_count,
        CASE
            WHEN mp.premise_count >= 5 AND p.price > mp.median_price * 10 THEN true
            WHEN mp.premise_count >= 5 AND p.price < mp.median_price * 0.1 THEN true
            ELSE false
        END AS is_outlier
        
        

    FROM prices AS p 
    LEFT JOIN get_median_price AS mp ON p.item_code = mp.item_code AND DATE_TRUNC('month', p.price_date) = mp.price_month
    LEFT JOIN items AS i ON p.item_code = i.item_code

)

SELECT * FROM results

