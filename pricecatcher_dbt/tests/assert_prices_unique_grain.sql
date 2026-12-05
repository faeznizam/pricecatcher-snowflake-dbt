-- to test duplication

SELECT
    price_date,
    premise_code, 
    item_code, 
    COUNT(*) AS n
FROM {{ ref('stg_prices')}}
GROUP BY price_date, premise_code, item_code
HAVING COUNT(*) > 1