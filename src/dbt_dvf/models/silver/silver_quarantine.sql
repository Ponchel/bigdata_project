-- Mutations involving an apartment but rejected by a data quality rule, with the reason.
-- Kept for audit instead of being silently dropped.
select
    id_mutation,
    reason,
    date_mutation,
    source_file,
    n_raw_lines,
    n_apartments,
    n_other_premises,
    n_property_values,
    valeur_fonciere,
    surface_reelle_bati,
    round(price_m2, 2) as price_m2
from {{ ref('silver_mutations') }}
where status = 'quarantine'
