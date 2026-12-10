-- The yearly gold table must account for every clean sale, no more, no less.
with g as (select sum(n_sales) as n from {{ ref('gold_price_m2_yearly') }}),
     s as (select count(*) as n from {{ ref('silver_apartment_sales') }})
select g.n as n_gold, s.n as n_silver from g, s where g.n <> s.n
