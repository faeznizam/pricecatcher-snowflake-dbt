-- to test price more than zero

SELECT * FROM {{ ref('stg_prices')}}
WHERE price <= 0
