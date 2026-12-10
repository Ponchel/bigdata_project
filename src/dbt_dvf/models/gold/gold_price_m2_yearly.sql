-- Answer to the research question: median price per m2 of apartments per year, with spread,
-- volume and year-over-year change. `n_months_covered` < 12 flags an incomplete year.
with sales as (
    select * from {{ ref('silver_apartment_sales') }}
),

yearly as (
    select
        sale_year,
        count(*)                                  as n_sales,
        count(distinct month(date_mutation))      as n_months_covered,
        quantile_cont(price_m2, 0.5)              as median_price_m2,
        quantile_cont(price_m2, 0.25)             as q1_price_m2,
        quantile_cont(price_m2, 0.75)             as q3_price_m2,
        avg(price_m2)                             as mean_price_m2,
        quantile_cont(surface_reelle_bati, 0.5)   as median_surface_m2,
        quantile_cont(valeur_fonciere, 0.5)       as median_price_eur
    from sales
    group by sale_year
)

select
    sale_year,
    n_sales,
    n_months_covered,
    round(median_price_m2, 2)                     as median_price_m2,
    round(q1_price_m2, 2)                         as q1_price_m2,
    round(q3_price_m2, 2)                         as q3_price_m2,
    round(mean_price_m2, 2)                       as mean_price_m2,
    round(median_surface_m2, 1)                   as median_surface_m2,
    round(median_price_eur, 0)                    as median_price_eur,
    round(100 * (median_price_m2 / lag(median_price_m2) over (order by sale_year) - 1), 2)
                                                  as yoy_change_pct
from yearly
order by sale_year
