-- Data quality report: number of mutations and raw lines affected by each rule,
-- plus line-level issues (exact duplicates, failed conversions, missing coordinates).
with mutations as (
    select * from {{ ref('silver_mutations') }}
),

lines as (
    select * from {{ ref('silver_dvf_lines') }}
),

by_reason as (
    select
        status,
        reason,
        count(*)                   as n_mutations,
        sum(n_raw_lines)           as n_raw_lines
    from mutations
    group by status, reason
),

line_issues as (
    select 'line_issue' as status, 'exact_duplicate_lines' as reason,
           count(distinct id_mutation) filter (where n_exact_duplicate_lines > 0) as n_mutations,
           sum(n_exact_duplicate_lines) as n_raw_lines
    from mutations
    union all
    select 'line_issue', 'unparsable_property_value',
           count(distinct id_mutation) filter (where valeur_fonciere_raw is not null and valeur_fonciere is null),
           count(*) filter (where valeur_fonciere_raw is not null and valeur_fonciere is null)
    from lines
    union all
    select 'line_issue', 'unparsable_surface',
           count(distinct id_mutation) filter (where surface_reelle_bati_raw is not null and surface_reelle_bati is null),
           count(*) filter (where surface_reelle_bati_raw is not null and surface_reelle_bati is null)
    from lines
    union all
    select 'line_issue', 'missing_coordinates',
           count(distinct id_mutation) filter (where latitude is null or longitude is null),
           count(*) filter (where latitude is null or longitude is null)
    from lines
)

select
    status,
    reason,
    n_mutations,
    n_raw_lines,
    case when status = 'line_issue' then null
         else round(100.0 * n_mutations / sum(n_mutations) filter (where status <> 'line_issue') over (), 2)
    end as pct_of_mutations
from (select * from by_reason union all select * from line_issues)
order by
    case status when 'kept' then 1 when 'quarantine' then 2 when 'out_of_scope' then 3 else 4 end,
    n_mutations desc
