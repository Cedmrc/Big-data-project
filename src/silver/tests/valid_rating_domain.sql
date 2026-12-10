select beer_name, brewery, style, review_overall, number_of_reviews
from {{ ref('beer_ratings') }}
where review_overall <= 0
    or review_overall > 5
    or number_of_reviews <= 0
