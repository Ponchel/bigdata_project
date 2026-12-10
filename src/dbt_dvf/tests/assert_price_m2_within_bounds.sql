-- Kept sales must respect the price per m2 and surface bounds of dbt_project.yml.
select *
from {{ ref('silver_apartment_sales') }}
where price_m2 < {{ var('price_m2_min') }}
   or price_m2 > {{ var('price_m2_max') }}
   or surface_reelle_bati < {{ var('surface_min_m2') }}
