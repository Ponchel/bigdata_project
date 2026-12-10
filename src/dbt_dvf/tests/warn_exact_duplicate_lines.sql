-- Data quality monitoring (warning): exact duplicate lines in the raw files.
-- They are removed in silver_mutations; the warning documents how many exist.
{{ config(severity = 'warn') }}
select line_hash, min(id_mutation) as id_mutation, count(*) as n_copies
from {{ ref('silver_dvf_lines') }}
group by line_hash
having count(*) > 1
