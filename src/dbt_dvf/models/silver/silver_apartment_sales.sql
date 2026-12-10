-- Clean dataset: one row per sale of a single apartment (with or without outbuildings such as
-- cellar or parking), with a valid date, value, surface and price per m2.
select
    id_mutation,
    date_mutation,
    year(date_mutation)                                   as sale_year,
    case when month(date_mutation) <= 6 then 1 else 2 end as half_year,
    code_commune,
    nom_commune,
    valeur_fonciere,
    surface_reelle_bati,
    surface_carrez,
    nombre_pieces,
    n_outbuildings,
    price_m2
from {{ ref('silver_mutations') }}
where status = 'kept'
