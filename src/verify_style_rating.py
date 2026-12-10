import csv
from argparse import ArgumentParser
from decimal import Decimal, InvalidOperation
from pathlib import Path

MIN_BEERS = 20
SCORE_TOLERANCE = Decimal("0.000001")


def calculate_style_rating(csv_path, style):
    beer_count = 0
    review_count = 0
    weighted_sum = Decimal(0)

    with csv_path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        required = {"Style", "review_overall", "number_of_reviews"}
        if not required.issubset(reader.fieldnames or []):
            raise SystemExit("The CSV is missing a required column.")

        for row in reader:
            if (row["Style"] or "").strip() != style:
                continue

            try:
                rating = Decimal(row["review_overall"] or "")
                reviews = int(row["number_of_reviews"] or "")
            except (InvalidOperation, ValueError):
                continue

            if rating.is_finite() and 0 < rating <= 5 and reviews > 0:
                beer_count += 1
                review_count += reviews
                weighted_sum += rating * reviews

    if beer_count < MIN_BEERS:
        raise SystemExit(
            f"{style} has {beer_count} valid beers. At least {MIN_BEERS} are required."
        )

    return beer_count, review_count, weighted_sum / review_count


def main():
    parser = ArgumentParser(description="Verify a saved Spark result against the raw CSV.")
    parser.add_argument("csv_path", type=Path)
    parser.add_argument("style")
    parser.add_argument("spark_score")
    parser.add_argument("spark_beers", type=int)
    parser.add_argument("spark_reviews", type=int)
    args = parser.parse_args()

    try:
        spark_score = Decimal(args.spark_score)
    except InvalidOperation:
        parser.error("spark_score must be a decimal number such as 4.269975.")
    if not spark_score.is_finite():
        parser.error("spark_score must be finite.")

    beers, reviews, score = calculate_style_rating(args.csv_path, args.style.strip())
    difference = abs(score - spark_score)

    print(f"Style {args.style}")
    print(
        f"Spark Parquet    beers={args.spark_beers} reviews={args.spark_reviews} "
        f"weighted_mean={spark_score}"
    )
    print(f"Independent CSV  beers={beers} reviews={reviews} weighted_mean={score:.9f}")
    print(f"Absolute score difference {difference:.9f}")

    if (
        beers != args.spark_beers
        or reviews != args.spark_reviews
        or difference > SCORE_TOLERANCE
    ):
        raise SystemExit("FAIL: The independent result differs from the Spark result.")

    print("PASS: The beer count, review count and weighted mean match.")


if __name__ == "__main__":
    main()
