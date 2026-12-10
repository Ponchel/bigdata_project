-- Median price per m2 by apartment size (number of main rooms) and year:
-- checks whether the trend is the same for small and large apartments.
with sales as (
    select
        *,
        case
            when nombre_pieces is null or nombre_pieces = 0 then 'unknown'
            when nombre_pieces >= 4 then '4+ rooms'
            else nombre_pieces || ' room' || case when nombre_pieces > 1 then 's' else '' end
        end as size_class
    from {{ ref('silver_apartment_sales') }}
)

select
    sale_year,
    size_class,
    count(*)                                      as n_sales,
    round(quantile_cont(price_m2, 0.5), 2)        as median_price_m2
from sales
group by sale_year, size_class
order by sale_year, size_class
