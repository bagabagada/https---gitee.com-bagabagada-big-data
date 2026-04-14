# -*- coding: utf-8 -*-
"""Spark Analysis: clean detail -> analysis/hot datasets."""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def parse_args():
    parser = argparse.ArgumentParser(description="Pork price analysis job")
    parser.add_argument("--input", required=True, help="Clean detail input path")
    parser.add_argument("--analysis-output", required=True, help="Analysis output path")
    parser.add_argument("--hot-output", required=True, help="Hot query output path")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = SparkSession.builder.appName("PorkPriceAnalysis").getOrCreate()

    df = spark.read.option("recursiveFileLookup", "true").json(args.input)

    daily = (
        df.groupBy("date", "province", "city", "category")
        .agg(
            F.avg("price").alias("price"),
            F.max("price").alias("maxPrice"),
            F.min("price").alias("minPrice"),
            F.count("id").alias("recordCount"),
        )
    )

    w = Window.partitionBy("province", "city", "category").orderBy("date")
    daily = (
        daily
        .withColumn("prev_price", F.lag("price", 1).over(w))
        .withColumn(
            "changeRate",
            F.when(F.col("prev_price").isNull(), F.lit(0.0))
            .otherwise(((F.col("price") - F.col("prev_price")) / F.col("prev_price")) * 100.0),
        )
        .drop("prev_price")
    )

    hot = (
        daily.withColumn("hot_score", F.col("recordCount") * F.abs(F.col("changeRate")))
        .withColumn("rankPrice", F.dense_rank().over(Window.partitionBy("date").orderBy(F.col("price").desc())))
    )

    monthly = (
        daily.withColumn("year_month", F.substring("date", 1, 7))
        .groupBy("year_month", "province", "city")
        .agg(
            F.avg("price").alias("price"),
            F.max("maxPrice").alias("maxPrice"),
            F.min("minPrice").alias("minPrice"),
            F.avg("changeRate").alias("changeRate"),
            F.stddev_pop("price").alias("volatility"),
        )
        .withColumn("yoyChange", F.lit(None).cast("double"))
        .withColumn("rankPrice", F.dense_rank().over(Window.partitionBy("year_month").orderBy(F.col("price").desc())))
        .withColumn("rankChange", F.lit(0))
    )

    (monthly.write.mode("overwrite").partitionBy("year_month", "province", "city").json(args.analysis_output))
    (hot.write.mode("overwrite").partitionBy("date", "province", "city").json(args.hot_output))

    spark.stop()


if __name__ == "__main__":
    main()
