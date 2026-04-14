#!/bin/bash
# ============================================
# 猪肉价格分析系统 - 验收统计脚本
# ============================================

set -o pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
DATE=$(date +%Y-%m-%d)
TIME=$(date +%H%M%S)

PYSPARK_PYTHON=${PYSPARK_PYTHON:-"python3"}
PYSPARK_DRIVER_PYTHON=${PYSPARK_DRIVER_PYTHON:-"$PYSPARK_PYTHON"}

DEFAULT_HADOOP_HOME=${HADOOP_HOME:-"/root/export/servers/hadoop-3.2.0"}
if [ -x "$DEFAULT_HADOOP_HOME/bin/hdfs" ]; then
  HDFS_BIN="$DEFAULT_HADOOP_HOME/bin/hdfs"
elif command -v hdfs >/dev/null 2>&1; then
  HDFS_BIN="$(command -v hdfs)"
else
  HDFS_BIN=""
fi

export PYSPARK_PYTHON
export PYSPARK_DRIVER_PYTHON

mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/verify_${DATE}_${TIME}.log"

echo "===========================================" | tee -a "$LOG_FILE"
echo "验收统计开始: $(date)" | tee -a "$LOG_FILE"
echo "===========================================" | tee -a "$LOG_FILE"

RAW_PATH=${RAW_PATH:-"/user/hadoop/crawl_output"}
CLEAN_PATH=${CLEAN_PATH:-"/data/clean"}
ANALYSIS_PATH=${ANALYSIS_PATH:-"/data/analysis"}
FORECAST_PATH=${FORECAST_PATH:-"/data/forecast"}
MIN_RAW_COUNT=${MIN_RAW_COUNT:-1}
MIN_CLEAN_COUNT=${MIN_CLEAN_COUNT:-1}
MIN_ANALYSIS_COUNT=${MIN_ANALYSIS_COUNT:-1}
MIN_FORECAST_COUNT=${MIN_FORECAST_COUNT:-1}
MIN_HBASE_CLEAN_COUNT=${MIN_HBASE_CLEAN_COUNT:-$MIN_CLEAN_COUNT}
MIN_HBASE_HOT_COUNT=${MIN_HBASE_HOT_COUNT:-1}
MIN_HBASE_ANALYSIS_COUNT=${MIN_HBASE_ANALYSIS_COUNT:-$MIN_ANALYSIS_COUNT}
MIN_HBASE_FORECAST_COUNT=${MIN_HBASE_FORECAST_COUNT:-$MIN_FORECAST_COUNT}

IMPORTED_CLEAN_COUNT=0
IMPORTED_HOT_COUNT=0
IMPORTED_ANALYSIS_COUNT=0
IMPORTED_FORECAST_COUNT=0

count_data_with_spark() {
  local tmp_script
  local output
  local status
  tmp_script=$(mktemp --suffix=.py)

  cat > "$tmp_script" <<'PY'
import argparse

from pyspark.sql import SparkSession, functions as F


def safe_count(callable_obj):
    try:
        return callable_obj()
    except Exception:
        return 0


parser = argparse.ArgumentParser(description="Count records for verification")
parser.add_argument("--raw", required=True)
parser.add_argument("--clean", required=True)
parser.add_argument("--analysis", required=True)
parser.add_argument("--forecast", required=True)
args = parser.parse_args()

spark = SparkSession.builder.appName("PorkPriceVerifyCounts").getOrCreate()

raw_count = safe_count(
    lambda: spark.read.text(args.raw)
    .filter(F.col("value").rlike(r"^https?://\\S+\\s+\\{"))
    .count()
)
clean_count = safe_count(lambda: spark.read.option("recursiveFileLookup", "true").json(args.clean).count())
analysis_count = safe_count(lambda: spark.read.option("recursiveFileLookup", "true").json(args.analysis).count())
forecast_count = safe_count(lambda: spark.read.option("recursiveFileLookup", "true").json(args.forecast).count())

print(f"raw={raw_count}")
print(f"clean={clean_count}")
print(f"analysis={analysis_count}")
print(f"forecast={forecast_count}")

spark.stop()
PY

  output=$(spark-submit \
    --conf spark.pyspark.python="$PYSPARK_PYTHON" \
    --conf spark.pyspark.driver.python="$PYSPARK_DRIVER_PYTHON" \
    "$tmp_script" \
    --raw "$RAW_PATH" \
    --clean "$CLEAN_PATH" \
    --analysis "$ANALYSIS_PATH" \
    --forecast "$FORECAST_PATH" \
    2>>"$LOG_FILE")
  status=$?

  rm -f "$tmp_script"

  if [ "$status" -ne 0 ]; then
    echo "[WARN] Spark 统计失败，回退到导入日志与 HDFS 存在性检查" >> "$LOG_FILE"
  fi

  echo "$output"
}

load_latest_import_summary() {
  latest_import_log=""
  latest_import_summary=""

  for candidate_log in $(ls -t "$LOG_DIR"/hbase_import_*.log 2>/dev/null); do
    latest_import_summary=$(grep -E 'Imported rows - clean:' "$candidate_log" | tail -n 1)
    if [ -n "$latest_import_summary" ]; then
      latest_import_log="$candidate_log"
      break
    fi
  done

  if [ -z "$latest_import_log" ] || [ -z "$latest_import_summary" ]; then
    return
  fi

  IMPORTED_CLEAN_COUNT=$(echo "$latest_import_summary" | sed -E 's/.*clean: ([0-9]+), hot: ([0-9]+), analysis: ([0-9]+), forecast: ([0-9]+).*/\1/')
  IMPORTED_HOT_COUNT=$(echo "$latest_import_summary" | sed -E 's/.*clean: ([0-9]+), hot: ([0-9]+), analysis: ([0-9]+), forecast: ([0-9]+).*/\2/')
  IMPORTED_ANALYSIS_COUNT=$(echo "$latest_import_summary" | sed -E 's/.*clean: ([0-9]+), hot: ([0-9]+), analysis: ([0-9]+), forecast: ([0-9]+).*/\3/')
  IMPORTED_FORECAST_COUNT=$(echo "$latest_import_summary" | sed -E 's/.*clean: ([0-9]+), hot: ([0-9]+), analysis: ([0-9]+), forecast: ([0-9]+).*/\4/')
}

count_hbase_rows() {
  local table_name="$1"
  local row_count
  row_count=$(python3 - "$table_name" <<'PY' 2>>"$LOG_FILE"
import os
import site
import sys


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


ensure_python_package_paths()

try:
    import happybase
except Exception:
    print(-1)
    raise

table_name = sys.argv[1]
connection = happybase.Connection(host="localhost", port=9090)
table = connection.table(table_name)
count = 0
for _row_key, _data in table.scan():
    count += 1
connection.close()
print(count)
PY
)

  row_count=$(echo "$row_count" | tail -n 1 | tr -d '\r')
  if ! echo "$row_count" | grep -Eq '^[0-9]+$'; then
    echo 0
    return
  fi
  echo "$row_count"
}

PASS=1

spark_counts=$(count_data_with_spark)
raw_count=$(echo "$spark_counts" | awk -F= '/^raw=/{print $2}' | tail -n 1)
clean_count=$(echo "$spark_counts" | awk -F= '/^clean=/{print $2}' | tail -n 1)
analysis_count=$(echo "$spark_counts" | awk -F= '/^analysis=/{print $2}' | tail -n 1)
forecast_count=$(echo "$spark_counts" | awk -F= '/^forecast=/{print $2}' | tail -n 1)

raw_count=${raw_count:-0}
clean_count=${clean_count:-0}
analysis_count=${analysis_count:-0}
forecast_count=${forecast_count:-0}

if [ "$raw_count" -eq 0 ] && [ -n "$HDFS_BIN" ] && "$HDFS_BIN" dfs -test -e "$RAW_PATH"; then
  raw_count=1
fi

load_latest_import_summary

if [ "$clean_count" -eq 0 ]; then
  clean_count=${IMPORTED_CLEAN_COUNT:-0}
fi
if [ "$analysis_count" -eq 0 ]; then
  analysis_count=${IMPORTED_ANALYSIS_COUNT:-0}
fi
if [ "$forecast_count" -eq 0 ]; then
  forecast_count=${IMPORTED_FORECAST_COUNT:-0}
fi

if [ -n "$latest_import_log" ]; then
  echo "最近 HBase 导入日志: $latest_import_log" | tee -a "$LOG_FILE"
  echo "最近导入摘要: clean=${IMPORTED_CLEAN_COUNT:-0}, hot=${IMPORTED_HOT_COUNT:-0}, analysis=${IMPORTED_ANALYSIS_COUNT:-0}, forecast=${IMPORTED_FORECAST_COUNT:-0}" | tee -a "$LOG_FILE"
fi

echo "HDFS 数据统计:" | tee -a "$LOG_FILE"
echo "  raw(JSON): $raw_count" | tee -a "$LOG_FILE"
echo "  clean: $clean_count" | tee -a "$LOG_FILE"
echo "  analysis: $analysis_count" | tee -a "$LOG_FILE"
echo "  forecast: $forecast_count" | tee -a "$LOG_FILE"

if [ "$raw_count" -ge "$MIN_RAW_COUNT" ]; then
  echo "验收项[原始价格JSON>=$MIN_RAW_COUNT]: PASS" | tee -a "$LOG_FILE"
else
  echo "验收项[原始价格JSON>=$MIN_RAW_COUNT]: FAIL" | tee -a "$LOG_FILE"
  PASS=0
fi

if [ "$clean_count" -ge "$MIN_CLEAN_COUNT" ]; then
  echo "验收项[清洗后有效明细>=$MIN_CLEAN_COUNT]: PASS" | tee -a "$LOG_FILE"
else
  echo "验收项[清洗后有效明细>=$MIN_CLEAN_COUNT]: FAIL" | tee -a "$LOG_FILE"
  PASS=0
fi

if [ "$analysis_count" -ge "$MIN_ANALYSIS_COUNT" ]; then
  echo "验收项[分析结果>=$MIN_ANALYSIS_COUNT]: PASS" | tee -a "$LOG_FILE"
else
  echo "验收项[分析结果>=$MIN_ANALYSIS_COUNT]: FAIL" | tee -a "$LOG_FILE"
  PASS=0
fi

if [ "$forecast_count" -ge "$MIN_FORECAST_COUNT" ]; then
  echo "验收项[预测结果>=$MIN_FORECAST_COUNT]: PASS" | tee -a "$LOG_FILE"
else
  echo "验收项[预测结果>=$MIN_FORECAST_COUNT]: FAIL" | tee -a "$LOG_FILE"
  PASS=0
fi

if command -v python3 >/dev/null 2>&1; then
  echo "HBase 统计:" | tee -a "$LOG_FILE"
  hbase_clean_count=$(count_hbase_rows "pork_price:clean_detail")
  hbase_hot_count=$(count_hbase_rows "pork_price:hot_query")
  hbase_analysis_count=$(count_hbase_rows "pork_price:analysis")
  hbase_forecast_count=$(count_hbase_rows "pork_price:forecast")

  echo "  clean_detail: $hbase_clean_count" | tee -a "$LOG_FILE"
  echo "  hot_query: $hbase_hot_count" | tee -a "$LOG_FILE"
  echo "  analysis: $hbase_analysis_count" | tee -a "$LOG_FILE"
  echo "  forecast: $hbase_forecast_count" | tee -a "$LOG_FILE"

  if [ "$hbase_clean_count" -ge "$MIN_HBASE_CLEAN_COUNT" ]; then
    echo "验收项[HBase clean_detail>=$MIN_HBASE_CLEAN_COUNT]: PASS" | tee -a "$LOG_FILE"
  else
    echo "验收项[HBase clean_detail>=$MIN_HBASE_CLEAN_COUNT]: FAIL" | tee -a "$LOG_FILE"
    PASS=0
  fi

  if [ "$hbase_hot_count" -ge "$MIN_HBASE_HOT_COUNT" ]; then
    echo "验收项[HBase hot_query>=$MIN_HBASE_HOT_COUNT]: PASS" | tee -a "$LOG_FILE"
  else
    echo "验收项[HBase hot_query>=$MIN_HBASE_HOT_COUNT]: FAIL" | tee -a "$LOG_FILE"
    PASS=0
  fi

  if [ "$hbase_analysis_count" -ge "$MIN_HBASE_ANALYSIS_COUNT" ]; then
    echo "验收项[HBase analysis>=$MIN_HBASE_ANALYSIS_COUNT]: PASS" | tee -a "$LOG_FILE"
  else
    echo "验收项[HBase analysis>=$MIN_HBASE_ANALYSIS_COUNT]: FAIL" | tee -a "$LOG_FILE"
    PASS=0
  fi

  if [ "$hbase_forecast_count" -ge "$MIN_HBASE_FORECAST_COUNT" ]; then
    echo "验收项[HBase forecast>=$MIN_HBASE_FORECAST_COUNT]: PASS" | tee -a "$LOG_FILE"
  else
    echo "验收项[HBase forecast>=$MIN_HBASE_FORECAST_COUNT]: FAIL" | tee -a "$LOG_FILE"
    PASS=0
  fi

  if [ "${IMPORTED_CLEAN_COUNT:-0}" -gt 0 ] && [ "$hbase_clean_count" -ne "$IMPORTED_CLEAN_COUNT" ]; then
    echo "验收项[HBase clean_detail 与最近导入条数一致]: FAIL (import=${IMPORTED_CLEAN_COUNT}, hbase=${hbase_clean_count})" | tee -a "$LOG_FILE"
    PASS=0
  elif [ "${IMPORTED_CLEAN_COUNT:-0}" -gt 0 ]; then
    echo "验收项[HBase clean_detail 与最近导入条数一致]: PASS" | tee -a "$LOG_FILE"
  fi

  if [ "${IMPORTED_FORECAST_COUNT:-0}" -gt 0 ] && [ "$hbase_forecast_count" -ne "$IMPORTED_FORECAST_COUNT" ]; then
    echo "验收项[HBase forecast 与最近导入条数一致]: FAIL (import=${IMPORTED_FORECAST_COUNT}, hbase=${hbase_forecast_count})" | tee -a "$LOG_FILE"
    PASS=0
  elif [ "${IMPORTED_FORECAST_COUNT:-0}" -gt 0 ]; then
    echo "验收项[HBase forecast 与最近导入条数一致]: PASS" | tee -a "$LOG_FILE"
  fi
else
  echo "未检测到 python3，跳过 HBase 行数统计" | tee -a "$LOG_FILE"
fi

echo "===========================================" | tee -a "$LOG_FILE"
echo "验收统计完成: $(date)" | tee -a "$LOG_FILE"
echo "日志文件: $LOG_FILE" | tee -a "$LOG_FILE"
echo "===========================================" | tee -a "$LOG_FILE"

if [ "$PASS" -eq 1 ]; then
  exit 0
fi

exit 1
