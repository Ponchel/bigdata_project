-- Finer time grain to locate the turning point of the market (semester).
select
    sale_year,
    half_year,
    sale_year || '-S' || half_year                as period,
    count(*)                                      as n_sales,
    round(quantile_cont(price_m2, 0.5), 2)        as median_price_m2
from {{ ref('silver_apartment_sales') }}
group by sale_year, half_year
order by sale_year, half_year
