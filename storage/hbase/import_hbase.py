# -*- coding: utf-8 -*-
"""Import clean/analysis/hot/forecast datasets into HBase via HappyBase."""

import argparse
import hashlib
import os
import site
import sys
import time
from pyspark.sql import SparkSession


def parse_args():
    parser = argparse.ArgumentParser(description="Import datasets to HBase")
    parser.add_argument("--zk-host", default="localhost", help="Zookeeper host")
    parser.add_argument("--zk-port", type=int, default=9090, help="HappyBase thrift port")
    parser.add_argument("--clean", required=True, help="Clean detail dataset path")
    parser.add_argument("--analysis", required=True, help="Analysis dataset path")
    parser.add_argument("--hot", required=True, help="Hot query dataset path")
    parser.add_argument("--forecast", required=True, help="Forecast dataset path")
    return parser.parse_args()


def safe_str(v):
    return "" if v is None else str(v)


def build_rowkey(record, fallback_fields):
    record_id = safe_str(record.get("id"))
    if record_id:
        return record_id
    return "#".join(safe_str(record.get(field)) for field in fallback_fields)


def build_hashed_rowkey(record, fields):
    payload = "#".join(safe_str(record.get(field)) for field in fields)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def ensure_python_package_paths():
    version = f"python{sys.version_info.major}.{sys.version_info.minor}"
    candidates = []
    for prefix in (sys.prefix, sys.exec_prefix, "/usr/local", "/usr"):
        for lib_dir in ("lib", "lib64"):
            path = os.path.join(prefix, lib_dir, version, "site-packages")
            if path not in candidates:
                candidates.append(path)

    for path in candidates:
        if os.path.isdir(path):
            site.addsitedir(path)


def build_connection(happybase_module, host, port):
    connection = happybase_module.Connection(host=host, port=port, autoconnect=False)
    connection.open()
    return connection


def put_rows(happybase_module, host, port, table_name, rows, rowkey_builder, family_builder):
    count = 0
    total = len(rows)
    if total == 0:
        print(f"[INFO] {table_name}: no rows to import", flush=True)
        return 0

    connection = None
    table = None

    def reopen_connection():
        nonlocal connection, table
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
        connection = build_connection(happybase_module, host, port)
        table = connection.table(table_name)

    print(f"[INFO] {table_name}: start importing {total} rows", flush=True)
    reopen_connection()

    try:
        for index, row in enumerate(rows, start=1):
            rowkey = rowkey_builder(row)
            data = family_builder(row)
            payload = {k.encode("utf-8"): safe_str(v).encode("utf-8") for k, v in data.items()}

            last_error = None
            for attempt in range(1, 4):
                try:
                    table.put(rowkey.encode("utf-8"), payload)
                    count += 1
                    break
                except Exception as exc:
                    last_error = exc
                    print(
                        f"[WARN] {table_name}: failed at row {index}/{total}, retry {attempt}/3, rowkey={rowkey}, error={exc}",
                        flush=True,
                    )
                    time.sleep(attempt)
                    reopen_connection()
            else:
                raise RuntimeError(
                    f"Failed to write row {index} to {table_name}, rowkey={rowkey}"
                ) from last_error

            if index % 200 == 0 or index == total:
                print(f"[INFO] {table_name}: imported {index}/{total} rows", flush=True)
                reopen_connection()
    finally:
        if connection is not None:
            connection.close()

    return count


def main():
    args = parse_args()
    ensure_python_package_paths()

    try:
        import thriftpy2._compat as thriftpy2_compat

        thriftpy2_compat.CYTHON = False
    except Exception:
        pass

    try:
        import happybase
    except ImportError as exc:
        raise RuntimeError("Missing dependency happybase. Please install: pip install happybase") from exc

    spark = SparkSession.builder.appName("PorkPriceHBaseImport").getOrCreate()

    clean_df = spark.read.option("recursiveFileLookup", "true").json(args.clean)
    analysis_df = spark.read.option("recursiveFileLookup", "true").json(args.analysis)
    hot_df = spark.read.option("recursiveFileLookup", "true").json(args.hot)
    forecast_df = spark.read.option("recursiveFileLookup", "true").json(args.forecast)

    print("[INFO] Loading clean dataset from Spark", flush=True)
    clean_rows = [r.asDict(recursive=True) for r in clean_df.toLocalIterator()]
    print(f"[INFO] Loaded clean dataset: {len(clean_rows)} rows", flush=True)

    print("[INFO] Loading analysis dataset from Spark", flush=True)
    analysis_rows = [r.asDict(recursive=True) for r in analysis_df.toLocalIterator()]
    print(f"[INFO] Loaded analysis dataset: {len(analysis_rows)} rows", flush=True)

    print("[INFO] Loading hot dataset from Spark", flush=True)
    hot_rows = [r.asDict(recursive=True) for r in hot_df.toLocalIterator()]
    print(f"[INFO] Loaded hot dataset: {len(hot_rows)} rows", flush=True)

    print("[INFO] Loading forecast dataset from Spark", flush=True)
    forecast_rows = [r.asDict(recursive=True) for r in forecast_df.toLocalIterator()]
    print(f"[INFO] Loaded forecast dataset: {len(forecast_rows)} rows", flush=True)

    c1 = put_rows(
        happybase,
        args.zk_host,
        args.zk_port,
        "pork_price:clean_detail",
        clean_rows,
        lambda r: build_hashed_rowkey(
            r,
            [
                "category",
                "Classification",
                "province",
                "city",
                "county",
                "date",
                "price",
                "priceType",
                "source",
            ],
        ),
        lambda r: {
            "base:id": r.get("id"),
            "base:category": r.get("category"),
            "base:Classification": r.get("Classification"),
            "base:province": r.get("province"),
            "base:city": r.get("city"),
            "base:county": r.get("county"),
            "base:date": r.get("date"),
            "price:price": r.get("price"),
            "price:priceType": r.get("priceType"),
            "meta:source": r.get("source"),
            "meta:createTime": r.get("createTime"),
            "meta:changeRate": r.get("changeRate"),
        },
    )

    c2 = put_rows(
        happybase,
        args.zk_host,
        args.zk_port,
        "pork_price:hot_query",
        hot_rows,
        lambda r: f"{safe_str(r.get('date'))}#{safe_str(r.get('province'))}#{safe_str(r.get('city'))}#{safe_str(r.get('category'))}",
        lambda r: {
            "base:date": r.get("date"),
            "base:province": r.get("province"),
            "base:city": r.get("city"),
            "base:category": r.get("category"),
            "stat:price": r.get("price"),
            "stat:maxPrice": r.get("maxPrice"),
            "stat:minPrice": r.get("minPrice"),
            "stat:changeRate": r.get("changeRate"),
            "stat:recordCount": r.get("recordCount"),
            "rank:rankPrice": r.get("rankPrice"),
            "rank:hot_score": r.get("hot_score"),
        },
    )

    c3 = put_rows(
        happybase,
        args.zk_host,
        args.zk_port,
        "pork_price:analysis",
        analysis_rows,
        lambda r: f"{safe_str(r.get('year_month'))}#{safe_str(r.get('province'))}#{safe_str(r.get('city'))}",
        lambda r: {
            "base:year_month": r.get("year_month"),
            "base:province": r.get("province"),
            "base:city": r.get("city"),
            "stat:price": r.get("price"),
            "stat:maxPrice": r.get("maxPrice"),
            "stat:minPrice": r.get("minPrice"),
            "stat:changeRate": r.get("changeRate"),
            "trend:yoyChange": r.get("yoyChange"),
            "trend:volatility": r.get("volatility"),
            "rank:rankPrice": r.get("rankPrice"),
            "rank:rankChange": r.get("rankChange"),
        },
    )

    c4 = put_rows(
        happybase,
        args.zk_host,
        args.zk_port,
        "pork_price:forecast",
        forecast_rows,
        lambda r: build_hashed_rowkey(
            r,
            ["category", "Classification", "province", "city", "county", "date", "modelType"],
        ),
        lambda r: {
            "base:category": r.get("category"),
            "base:Classification": r.get("Classification"),
            "base:province": r.get("province"),
            "base:city": r.get("city"),
            "base:county": r.get("county"),
            "base:date": r.get("date"),
            "pred:predictedPrice": r.get("predictedPrice"),
            "pred:modelType": r.get("modelType"),
            "pred:createTime": r.get("createTime"),
            "feature:ma7": r.get("ma7"),
            "feature:changeRate": r.get("changeRate"),
        },
    )

    print(f"Imported rows - clean: {c1}, hot: {c2}, analysis: {c3}, forecast: {c4}")
    spark.stop()


if __name__ == "__main__":
    main()
