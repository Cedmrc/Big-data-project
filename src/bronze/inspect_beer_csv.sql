CREATE TEMP VIEW beer_bronze AS
SELECT *
FROM read_csv(
    getvariable('beer_csv'),
    header = true,
    delim = ',',
    quote = '"',
    escape = '"',
    all_varchar = true
);

WITH parsed AS (
    SELECT
        nullif(trim("Style"), '') AS style,
        try_cast(review_overall AS DOUBLE) AS rating,
        try_cast(number_of_reviews AS BIGINT) AS reviews,
        trim("Description") AS description
    FROM beer_bronze
)
SELECT
    count(*) AS beer_rows,
    count(DISTINCT style) AS beer_styles,
    count(*) FILTER (
        WHERE style IS NULL OR rating IS NULL OR NOT isfinite(rating)
            OR rating <= 0 OR rating > 5 OR reviews IS NULL OR reviews <= 0
    ) AS invalid_scoring_rows,
    count(*) FILTER (WHERE reviews = 1) AS single_review_rows,
    count(*) FILTER (WHERE description = 'error entering this description')
        AS placeholder_descriptions
FROM parsed;

WITH repeated_names AS (
    SELECT "Name", count(*) AS occurrences
    FROM beer_bronze
    GROUP BY "Name"
    HAVING count(*) > 1
)
SELECT count(*) AS repeated_beer_names, sum(occurrences) AS rows_with_repeated_names
FROM repeated_names;

SELECT "Name" AS beer, count(*) AS occurrences, count(DISTINCT "Brewery") AS breweries
FROM beer_bronze
WHERE "Name" = 'Oktoberfest'
GROUP BY "Name";

SELECT "Name" AS beer, "Description" AS raw_description
FROM beer_bronze
WHERE trim("Description") = 'error entering this description';
