{{ config(materialized='external', format='parquet', location=env_var('BEER_SILVER_PARQUET')) }}

with typed as (
    select
        nullif(trim("Name"), '') as beer_name,
        nullif(trim("Brewery"), '') as brewery,
        nullif(trim("Style"), '') as style,
        try_cast(trim(review_overall) as decimal(7, 6)) as review_overall,
        case
            when regexp_full_match(trim(number_of_reviews), '[0-9]+')
                then try_cast(trim(number_of_reviews) as bigint)
        end as number_of_reviews
    from {{ source('bronze', 'beer_profile_and_ratings') }}
)

select beer_name, brewery, style, review_overall, number_of_reviews
from typed
where beer_name is not null
    and brewery is not null
    and style is not null
    and review_overall > 0
    and review_overall <= 5
    and number_of_reviews > 0
order by style, brewery, beer_name
