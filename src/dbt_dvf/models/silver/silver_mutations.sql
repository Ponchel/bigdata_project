-- One row per mutation (sale), classified as `kept`, `quarantine` or `out_of_scope`.
-- Every mutation of the bronze layer appears exactly once (see tests/assert_mutation_conservation.sql),
-- so the number of rows affected by each data quality rule is directly measurable.

with lines as (
    select * from {{ ref('silver_dvf_lines') }}
),

-- 1. exact duplicate lines (same content repeated in the raw file) are counted, then removed
dedup_stats as (
    select
        id_mutation,
        count(*)                                  as n_raw_lines,
        count(*) - count(distinct line_hash)      as n_exact_duplicate_lines
    from lines
    group by id_mutation
),

unique_lines as (
    select *
    from lines
    qualify row_number() over (partition by line_hash order by source_file) = 1
),

-- 2. aggregation at the mutation grain: the property value is repeated on every line,
--    so it must be taken once and never summed
per_mutation as (
    select
        id_mutation,
        min(date_mutation)                                                    as date_mutation,
        count(*) filter (where date_mutation is null)                         as n_invalid_dates,
        min(file_year)                                                        as file_year,
        min(source_file)                                                      as source_file,
        min(code_commune)                                                     as code_commune,
        min(nom_commune)                                                      as nom_commune,
        count(distinct nature_mutation)                                       as n_natures,
        min(nature_mutation)                                                  as nature_mutation,
        count(distinct valeur_fonciere)                                       as n_property_values,
        max(valeur_fonciere)                                                  as valeur_fonciere,
        -- an apartment repeated on several parcels has the same lot / surface / rooms
        count(distinct case when code_type_local = '2' then concat_ws('|',
            coalesce(lot1_numero, ''),
            coalesce(cast(surface_reelle_bati as varchar), ''),
            coalesce(cast(nombre_pieces_principales as varchar), '')) end)    as n_apartments,
        count(*) filter (where code_type_local in ('1', '4'))                 as n_other_premises,
        count(*) filter (where code_type_local = '3')                         as n_outbuildings,
        max(surface_reelle_bati) filter (where code_type_local = '2')         as surface_reelle_bati,
        max(lot1_surface_carrez) filter (where code_type_local = '2')         as surface_carrez,
        max(nombre_pieces_principales) filter (where code_type_local = '2')   as nombre_pieces
    from unique_lines
    group by id_mutation
),

-- 3. data quality rules, evaluated in order: the first failing rule gives the reason
classified as (
    select
        m.*,
        d.n_raw_lines,
        d.n_exact_duplicate_lines,
        m.valeur_fonciere / nullif(m.surface_reelle_bati, 0) as price_m2,
        case
            when m.n_natures > 1                                         then 'multiple_natures'
            when m.nature_mutation is distinct from 'Vente'              then 'out_of_scope_nature'
            when m.n_apartments = 0                                      then 'out_of_scope_no_apartment'
            when m.date_mutation is null or m.n_invalid_dates > 0        then 'invalid_date'
            when year(m.date_mutation) <> m.file_year                    then 'date_outside_file_year'
            when m.n_property_values > 1                                 then 'multiple_property_values'
            when m.valeur_fonciere is null or m.valeur_fonciere <= 0     then 'missing_property_value'
            when m.n_apartments > 1                                      then 'multiple_apartments'
            when m.n_other_premises > 0                                  then 'mixed_mutation'
            when m.surface_reelle_bati is null or m.surface_reelle_bati = 0 then 'missing_surface'
            when m.surface_reelle_bati < {{ var('surface_min_m2') }}     then 'surface_below_min'
            when m.valeur_fonciere / m.surface_reelle_bati < {{ var('price_m2_min') }} then 'price_m2_too_low'
            when m.valeur_fonciere / m.surface_reelle_bati > {{ var('price_m2_max') }} then 'price_m2_too_high'
            else 'ok'
        end as reason
    from per_mutation m
    join dedup_stats d using (id_mutation)
)

select
    *,
    case
        when reason = 'ok' then 'kept'
        when reason like 'out_of_scope%' then 'out_of_scope'
        else 'quarantine'
    end as status
from classified
