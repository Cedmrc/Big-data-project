select beer_name, brewery, style, count(*) as occurrences
from {{ ref('beer_ratings') }}
group by beer_name, brewery, style
having count(*) > 1
