-- Data quality monitoring (warning): mutations dated outside the year of their file.
{{ config(severity = 'warn') }}
select id_mutation, date_mutation, file_year, source_file
from {{ ref('silver_mutations') }}
where year(date_mutation) <> file_year
