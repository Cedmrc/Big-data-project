import csv
from argparse import ArgumentParser
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

from src.verify_style_rating import MIN_BEERS, calculate_style_rating


COLUMNS = ["rank", "style", "beer_count", "total_reviews", "weighted_mean"]
EXPECTED_STYLE_COUNT = 91
SIX_DECIMAL_PLACES = Decimal("0.000001")


def verify_ranking(ranking_path, raw_path):
    with ranking_path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != COLUMNS:
            raise SystemExit(f"Unexpected Gold columns: {reader.fieldnames}")
        rows = list(reader)

    if len(rows) != EXPECTED_STYLE_COUNT or len({row["style"] for row in rows}) != len(rows):
        raise SystemExit(f"Expected {EXPECTED_STYLE_COUNT} unique Gold styles.")
    if [int(row["rank"]) for row in rows] != list(range(1, len(rows) + 1)):
        raise SystemExit("Gold ranks must be consecutive and in export order.")
    if any(int(row["beer_count"]) < MIN_BEERS or int(row["total_reviews"]) <= 0 for row in rows):
        raise SystemExit("A Gold style falls outside the eligibility rules.")

    ratings = [Decimal(row["weighted_mean"]) for row in rows]
    if any(not score.is_finite() or not 0 < score <= 5 for score in ratings):
        raise SystemExit("A Gold score falls outside the rating scale.")
    if ratings != sorted(ratings, reverse=True):
        raise SystemExit("Gold scores are out of rank order.")

    first = rows[0]
    if first["style"] != "Wild Ale":
        raise SystemExit(f"Expected Wild Ale at rank 1, but found {first['style']}.")
    beers, reviews, independent_score = calculate_style_rating(raw_path, first["style"])
    rounded_score = independent_score.quantize(SIX_DECIMAL_PLACES, rounding=ROUND_HALF_UP)
    if (int(first["beer_count"]), int(first["total_reviews"]), ratings[0]) != (beers, reviews, rounded_score):
        raise SystemExit("The Gold Wild Ale result differs from the independent Bronze CSV calculation.")

    print(f"Gold ranked styles {len(rows)}")
    print(f"Independent Wild Ale check beers={beers} reviews={reviews} weighted_mean={independent_score:.9f}")
    print("PASS: Gold rank 1 matches the independent Bronze CSV calculation.")


def main():
    parser = ArgumentParser(description="Verify the beer style Gold ranking.")
    parser.add_argument("ranking_csv", type=Path)
    parser.add_argument("bronze_csv", type=Path)
    args = parser.parse_args()
    verify_ranking(args.ranking_csv, args.bronze_csv)


if __name__ == "__main__":
    main()
