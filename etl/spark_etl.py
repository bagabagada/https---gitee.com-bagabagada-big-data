# -*- coding: utf-8 -*-
"""Spark ETL: raw JSON -> clean detail dataset."""

import argparse
import csv
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


PRODUCT_CLASSIFICATIONS = {
    "生猪": {"外三元", "内三元", "土杂猪"},
    "仔猪": {"10公斤内三元", "15公斤内三元", "20公斤内三元", "10公斤外三元", "15公斤外三元", "20公斤外三元", "10公斤土杂猪", "15公斤土杂猪", "20公斤土杂猪"},
    "猪肉": {"白条肉", "精瘦肉"},
    "种母猪": {"长白母猪", "大白母猪", "杜洛克母猪", "二元母猪"},
    "种公猪": {"长白公猪", "大白公猪"},
}

CLASSIFICATION_TO_CATEGORY = {
    classification: category
    for category, classifications in PRODUCT_CLASSIFICATIONS.items()
    for classification in classifications
}


def parse_args():
    parser = argparse.ArgumentParser(description="Pork price ETL job")
    parser.add_argument("--input", required=True, help="Raw crawler output path")
    parser.add_argument("--output", required=True, help="Clean output path")
    parser.add_argument(
        "--city-mapping",
        default=os.path.join(os.path.dirname(__file__), "reference", "city_mapping.csv"),
        help="Province/county to city mapping CSV path",
    )
    return parser.parse_args()


def normalize_text(value):
    if value is None:
        return ""
    return str(value).strip().replace(" ", "")


def load_city_mapping(mapping_path):
    mapping = {}
    if not mapping_path or not os.path.exists(mapping_path):
        return mapping

    with open(mapping_path, "r", encoding="utf-8-sig", newline="") as mapping_file:
        reader = csv.DictReader(mapping_file)
        for row in reader:
            province = normalize_text(row.get("province"))
            county = normalize_text(row.get("county"))
            city = normalize_text(row.get("city"))
            if province and county and city:
                mapping[(province, county)] = city
    return mapping


def build_city_resolver(mapping):
    direct_admin = {
        "北京": "北京市",
        "北京市": "北京市",
        "上海": "上海市",
        "上海市": "上海市",
        "天津": "天津市",
        "天津市": "天津市",
        "重庆": "重庆市",
        "重庆市": "重庆市",
    }

    def resolve_city(raw_city, province, county):
        raw_city = normalize_text(raw_city)
        province = normalize_text(province)
        county = normalize_text(county)

        if province in direct_admin:
            return direct_admin[province]

        if (province, county) in mapping:
            return mapping[(province, county)]

        if raw_city:
            return raw_city

        if county.endswith(("市", "州", "盟", "地区")):
            return county

        return ""

    return resolve_city


def build_product_resolver():
    def resolve_category(category, classification):
        category = normalize_text(category)
        classification = normalize_text(classification)

        inferred_category = CLASSIFICATION_TO_CATEGORY.get(classification)
        if inferred_category:
            return inferred_category

        if category in PRODUCT_CLASSIFICATIONS:
            return category

        return "未知"

    def resolve_classification(category, classification):
        category = normalize_text(category)
        classification = normalize_text(classification)

        if category in PRODUCT_CLASSIFICATIONS and classification in PRODUCT_CLASSIFICATIONS[category]:
            return classification

        return ""

    return resolve_category, resolve_classification


def main():
    args = parse_args()
    spark = SparkSession.builder.appName("PorkPriceETL").getOrCreate()
    city_mapping = load_city_mapping(args.city_mapping)
    city_resolver = F.udf(build_city_resolver(city_mapping), T.StringType())
    category_resolver_func, classification_resolver_func = build_product_resolver()
    category_resolver = F.udf(category_resolver_func, T.StringType())
    classification_resolver = F.udf(classification_resolver_func, T.StringType())

    schema = T.StructType([
        T.StructField("url", T.StringType()),
        T.StructField("date", T.StringType()),
        T.StructField("province", T.StringType()),
        T.StructField("city", T.StringType()),
        T.StructField("county", T.StringType()),
        T.StructField("price", T.DoubleType()),
        T.StructField("unit", T.StringType()),
        T.StructField("crawl_time", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("Classification", T.StringType()),
    ])

    text_df = spark.read.text(args.input)
    payload = F.when(
        F.instr(F.col("value"), "\t") > 0,
        F.expr("substring(value, instr(value, '\t') + 1)")
    ).otherwise(F.col("value"))
    json_lines = text_df.select(payload.alias("json_payload")).filter(F.col("json_payload").startswith("{"))
    parsed = json_lines.select(F.from_json(F.col("json_payload"), schema).alias("j")).select("j.*")

    clean_df = (
        parsed
        .filter(F.col("price").isNotNull())
        .filter(F.col("province").isNotNull())
        .filter(F.col("category").isNotNull())
        .withColumn("date", F.to_date("date", "yyyy-MM-dd"))
        .withColumn("date", F.date_format("date", "yyyy-MM-dd"))
        .withColumn("province", F.regexp_replace(F.col("province"), "\\s+", ""))
        .withColumn("city", F.regexp_replace(F.coalesce(F.col("city"), F.lit("")), "\\s+", ""))
        .withColumn("county", F.regexp_replace(F.coalesce(F.col("county"), F.lit("未知")), "\\s+", ""))
        .withColumn("category", category_resolver(F.col("category"), F.col("Classification")))
        .withColumn("Classification", classification_resolver(F.col("category"), F.col("Classification")))
        .withColumn("city", city_resolver(F.col("city"), F.col("province"), F.col("county")))
        .withColumn("priceType", F.coalesce(F.col("unit"), F.lit("元/斤")))
        .withColumn("createTime", F.coalesce(F.col("crawl_time"), F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss")))
        .withColumn("changeRate", F.lit(0.0))
        .filter(F.length(F.col("category")) > 0)
        .filter(F.length(F.col("Classification")) > 0)
        .dropDuplicates(["category", "Classification", "province", "city", "county", "date", "price", "source"])
    )

    result = clean_df.select(
        F.sha2(
            F.concat_ws(
                "#",
                "category",
                "Classification",
                "province",
                "city",
                "county",
                "date",
                F.col("price").cast("string"),
                "priceType",
                "source",
            ),
            256,
        ).alias("id"),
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
        F.lit(None).cast("double").alias("predictedPrice"),
        "createTime"
    )

    (
        result
        .repartition("category", "province", "city", "date")
        .write
        .mode("overwrite")
        .partitionBy("category", "province", "city", "date")
        .json(args.output)
    )

    spark.stop()


if __name__ == "__main__":
    main()
