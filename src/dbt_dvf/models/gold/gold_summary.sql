-- One-row answer to the research question, computed on complete years only (12 months covered).
with complete_years as (
    select * from {{ ref('gold_price_m2_yearly') }} where n_months_covered = 12
),
first_year as (select * from complete_years order by sale_year asc limit 1),
last_year  as (select * from complete_years order by sale_year desc limit 1),
peak_year  as (select * from complete_years order by median_price_m2 desc limit 1),
trough_after_peak as (
    select c.* from complete_years c, peak_year p
    where c.sale_year >= p.sale_year
    order by c.median_price_m2 asc limit 1
)

select
    f.sale_year                                                    as first_year,
    f.median_price_m2                                              as first_median_price_m2,
    l.sale_year                                                    as last_year,
    l.median_price_m2                                              as last_median_price_m2,
    round(100 * (l.median_price_m2 / f.median_price_m2 - 1), 2)    as total_change_pct,
    p.sale_year                                                    as peak_year,
    p.median_price_m2                                              as peak_median_price_m2,
    t.sale_year                                                    as trough_year_after_peak,
    t.median_price_m2                                              as trough_median_price_m2,
    round(100 * (t.median_price_m2 / p.median_price_m2 - 1), 2)    as peak_to_trough_pct,
    (select sum(n_sales) from complete_years)                      as n_sales_complete_years
from first_year f, last_year l, peak_year p, trough_after_peak t
