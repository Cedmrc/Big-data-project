-- Reference totals for the Bronze CSV verified by run_silver.sh.
with per_style as (
    select style, count(*) as beers, sum(number_of_reviews) as reviews
    from {{ ref('beer_ratings') }}
    group by style
),
observed as (
    select
        sum(beers) as beer_rows,
        count(*) as styles,
        sum(reviews) as review_count,
        count(*) filter (where beers >= 20) as eligible_styles
    from per_style
)

select *
from observed
where beer_rows is distinct from 3197
    or styles is distinct from 111
    or review_count is distinct from 745812
    or eligible_styles is distinct from 91
