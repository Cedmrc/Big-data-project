from argparse import ArgumentParser

from pyspark.sql import SparkSession, functions as F


def read_ratings(spark, raw_uri):
    return (
        spark.read.option("header", True)
        .option("escape", '"')
        .csv(raw_uri)
        .select(
            F.trim(F.col("Style")).alias("style"),
            F.col("review_overall").try_cast("double").alias("review_overall"),
            F.col("number_of_reviews").try_cast("long").alias("number_of_reviews"),
        )
    )


def main():
    parser = ArgumentParser(description="Read and validate the beer ratings CSV.")
    parser.add_argument("raw_uri", help="S3A path to the original CSV")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("Beer ratings input validation").getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        ratings = read_ratings(spark, args.raw_uri)
        rating = F.col("review_overall")
        valid = (
            (F.length("style") > 0)
            & (rating > 0)
            & (rating <= 5)
            & (F.col("number_of_reviews") > 0)
        )
        stats = ratings.agg(
            F.count("*").alias("input_rows"),
            F.count(F.when(valid, 1)).alias("valid_rows"),
            F.count_distinct(F.when(valid, F.col("style"))).alias("styles"),
        ).first()

        print(f"Input {args.raw_uri}")
        print(f"Spark master {spark.sparkContext.master}")
        print(f"Spark application {spark.sparkContext.applicationId}")
        print(f"Input rows {stats.input_rows}")
        print(f"Valid rows {stats.valid_rows}")
        print(f"Invalid rows {stats.input_rows - stats.valid_rows}")
        print(f"Distinct valid styles {stats.styles}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
