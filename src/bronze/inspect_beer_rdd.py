import csv
from argparse import ArgumentParser
from decimal import Decimal, InvalidOperation

MIN_BEERS = 20


def parse_rating(line, indices):
    try:
        row = next(csv.reader([line]), [])
        style = row[indices[0]].strip()
        rating = Decimal(row[indices[1]])
        reviews = int(row[indices[2]])
    except (csv.Error, IndexError, InvalidOperation, ValueError):
        return None

    if style and rating.is_finite() and 0 < rating <= 5 and reviews > 0:
        return style, (1, reviews, rating * reviews)
    return None


def add_style_totals(left, right):
    return left[0] + right[0], left[1] + right[1], left[2] + right[2]


def rank_eligible_styles(totals):
    return sorted(
        (
            (style, beers, reviews, weighted_total / reviews)
            for style, (beers, reviews, weighted_total) in totals
            if beers >= MIN_BEERS
        ),
        key=lambda row: (-row[3], row[0]),
    )


def main():
    from pyspark.sql import SparkSession

    parser = ArgumentParser(description="Audit the Bronze beer CSV with Spark RDDs.")
    parser.add_argument("csv_path", help="Local copy of the exact Bronze CSV")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Beer Bronze RDD audit").getOrCreate()
    try:
        context = spark.sparkContext
        context.setLogLevel("WARN")
        lines = context.textFile(args.csv_path)
        header_line = lines.first()
        header = next(csv.reader([header_line.lstrip("\ufeff")]))
        fields = ("Style", "review_overall", "number_of_reviews")
        indices = tuple(header.index(field) for field in fields)
        raw_records = lines.filter(lambda line: line != header_line)
        totals = (
            raw_records.map(lambda line: parse_rating(line, indices))
            .filter(lambda row: row is not None)
            .reduceByKey(add_style_totals)
            .collect()
        )
        ranking = rank_eligible_styles(totals)

        print(f"Spark application {context.applicationId}")
        print(f"Input partitions {lines.getNumPartitions()}")
        print(f"Bronze records {raw_records.count()}")
        print(f"Valid records {sum(values[0] for _, values in totals)}")
        print(f"Beer styles {len(totals)}")
        print(f"Styles eligible for the ranking {len(ranking)}")
        for rank, (style, beers, reviews, score) in enumerate(ranking[:3], start=1):
            print(f"{rank} | {style} | {beers} beers | {reviews} reviews | {score:.6f}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
