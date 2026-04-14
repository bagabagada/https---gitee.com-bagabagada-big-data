# -*- coding: utf-8 -*-
"""Spark Forecast: baseline moving-average forecast."""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def parse_args():
    parser = argparse.ArgumentParser(description="Pork price forecast job")
    parser.add_argument("--input", required=True, help="Clean detail input path")
    parser.add_argument("--output", required=True, help="Forecast output path")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = SparkSession.builder.appName("PorkPriceForecast").getOrCreate()

    df = spark.read.option("recursiveFileLookup", "true").json(args.input)

    daily = (
        df.groupBy("date", "province", "city", "county", "category", "Classification")
        .agg(
            F.avg("price").alias("price"),
            F.first("priceType", ignorenulls=True).alias("priceType"),
            F.first("source", ignorenulls=True).alias("source"),
        )
    )

    w = Window.partitionBy("province", "city", "category", "Classification").orderBy("date").rowsBetween(-6, 0)
    with_ma = daily.withColumn("ma7", F.avg("price").over(w))

    latest_date_df = with_ma.agg(F.max("date").alias("max_date"))
    latest = with_ma.join(latest_date_df, with_ma.date == latest_date_df.max_date, "inner").drop("max_date")

    forecast = (
        latest
        .withColumn("predictedPrice", F.round(F.col("ma7"), 2))
        .withColumn("changeRate", F.lit(0.0))
        .withColumn("date", F.date_format(F.date_add(F.to_date("date", "yyyy-MM-dd"), 1), "yyyy-MM-dd"))
        .withColumn("createTime", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("modelType", F.lit("ma7_baseline"))
        .withColumn(
            "id",
            F.sha2(
                F.concat_ws(
                    "#",
                    "category",
                    "Classification",
                    "province",
                    "city",
                    "county",
                    "date",
                    "modelType",
                ),
                256,
            ),
        )
        .select(
            "id",
            "category",
            "Classification",
            "province",
            "city",
            "county",
            "date",
            "price",
            "priceType",
            "source",
            F.lit(None).cast("double").alias("yield"),
            "changeRate",
            "predictedPrice",
            "createTime",
            "modelType",
            "ma7"
        )
    )

    forecast.write.mode("overwrite").partitionBy("date", "province", "city").json(args.output)

    spark.stop()


if __name__ == "__main__":
    main()
