-- Every mutation of the bronze layer must appear exactly once in silver_mutations:
-- nothing is lost silently, every rejection is explained by a reason.
with bronze as (select count(distinct id_mutation) as n from {{ ref('silver_dvf_lines') }}),
     classified as (select count(*) as n from {{ ref('silver_mutations') }})
select bronze.n as n_bronze, classified.n as n_classified
from bronze, classified
where bronze.n <> classified.n
