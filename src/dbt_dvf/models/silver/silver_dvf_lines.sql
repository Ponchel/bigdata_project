-- Typed DVF lines. No line is removed here: try_cast turns invalid values into NULL and the
-- raw value is kept next to it, so conversion failures are measurable in the quality report.
{% set cols = dvf_columns() %}

with source as (
    select * from {{ source('bronze', 'dvf') }}
)

select
    id_mutation,
    try_cast(date_mutation as date)                         as date_mutation,
    date_mutation                                           as date_mutation_raw,
    try_cast(numero_disposition as integer)                 as numero_disposition,
    nature_mutation,
    try_cast(valeur_fonciere as double)                     as valeur_fonciere,
    valeur_fonciere                                         as valeur_fonciere_raw,
    code_postal,
    code_commune,
    nom_commune,
    id_parcelle,
    lot1_numero,
    try_cast(lot1_surface_carrez as double)                 as lot1_surface_carrez,
    try_cast(nombre_lots as integer)                        as nombre_lots,
    -- normalised code ('2.0' or ' 2' -> '2'): 1 house, 2 apartment, 3 outbuilding, 4 commercial
    regexp_replace(trim(code_type_local), '\.0+$', '')      as code_type_local,
    type_local,
    try_cast(surface_reelle_bati as double)                 as surface_reelle_bati,
    surface_reelle_bati                                     as surface_reelle_bati_raw,
    try_cast(nombre_pieces_principales as integer)          as nombre_pieces_principales,
    try_cast(longitude as double)                           as longitude,
    try_cast(latitude as double)                            as latitude,
    regexp_extract(filename, '[^/]+$')                      as source_file,
    try_cast(regexp_extract(filename, '_([0-9]{4})\.csv$', 1) as integer) as file_year,
    -- fingerprint of the whole raw line, used to detect exact duplicate lines
    md5(concat_ws('|', {% for c in cols %}coalesce({{ c }}, ''){% if not loop.last %}, {% endif %}{% endfor %})) as line_hash
from source
