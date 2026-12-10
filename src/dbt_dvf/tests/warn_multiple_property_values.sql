-- Data quality monitoring (warning): mutations whose lines carry different property values
-- (several dispositions), the price cannot be attributed to one apartment.
{{ config(severity = 'warn') }}
select id_mutation, n_property_values, n_raw_lines
from {{ ref('silver_mutations') }}
where n_property_values > 1
