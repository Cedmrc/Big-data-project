CREATE SCHEMA IF NOT EXISTS polaris.gold;

CREATE OR REPLACE TABLE polaris.gold.beer_style_ratings
WITH (format = 'PARQUET', format_version = 2)
AS
WITH style_totals AS (
    SELECT
        style,
        count(*) AS beer_count,
        sum(number_of_reviews) AS total_reviews,
        sum(review_overall * CAST(number_of_reviews AS DECIMAL(19, 0))) AS weighted_sum
    FROM polaris.silver.beer_ratings FOR VERSION AS OF __SILVER_SNAPSHOT__
    GROUP BY style
    HAVING count(*) >= 20
), style_scores AS (
    SELECT
        style,
        beer_count,
        total_reviews,
        CAST(weighted_sum AS DECIMAL(38, 18)) / CAST(total_reviews AS DECIMAL(19, 0)) AS score
    FROM style_totals
)
SELECT
    row_number() OVER (ORDER BY score DESC, style ASC) AS "rank",
    style,
    beer_count,
    total_reviews,
    CAST(round(score, 6) AS DECIMAL(7, 6)) AS weighted_mean
FROM style_scores;
