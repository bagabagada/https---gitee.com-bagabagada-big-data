#!/bin/bash
# ============================================
# 猪肉价格分析系统 - HBase 导入脚本
# ============================================

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
DATE=$(date +%Y-%m-%d)
TIME=$(date +%H%M%S)

mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/hbase_import_${DATE}_${TIME}.log"

echo "==========================================="
echo "开始执行 HBase 导入任务"
echo "时间: $(date)"
echo "===========================================" | tee -a "$LOG_FILE"

ZK_HOST=${ZK_HOST:-"localhost"}
ZK_PORT=${ZK_PORT:-9090}
SKIP_CREATE_TABLES=${SKIP_CREATE_TABLES:-0}

DEFAULT_PYTHON=${DEFAULT_PYTHON:-"/usr/bin/python3"}
if [ ! -x "$DEFAULT_PYTHON" ]; then
  DEFAULT_PYTHON="python3"
fi

PYSPARK_PYTHON=${PYSPARK_PYTHON:-"$DEFAULT_PYTHON"}
PYSPARK_DRIVER_PYTHON=${PYSPARK_DRIVER_PYTHON:-"$PYSPARK_PYTHON"}

export PYSPARK_PYTHON
export PYSPARK_DRIVER_PYTHON

PYTHON_SITE_PACKAGES=$($PYSPARK_DRIVER_PYTHON - <<'PY'
import site
import sys

paths = []
for getter_name in ("getsitepackages", "getusersitepackages"):
  getter = getattr(site, getter_name, None)
  if getter is None:
    continue
  value = getter()
  if isinstance(value, str):
    value = [value]
  for path in value:
    if path and path not in paths:
      paths.append(path)

version = f"python{sys.version_info.major}.{sys.version_info.minor}"
for prefix in (sys.prefix, sys.exec_prefix, "/usr/local", "/usr"):
  for lib_dir in ("lib", "lib64"):
    path = f"{prefix}/{lib_dir}/{version}/site-packages"
    if path not in paths:
      paths.append(path)

print(":".join(paths))
PY
)

if [ -n "$PYTHON_SITE_PACKAGES" ]; then
  export PYTHONPATH="$PYTHON_SITE_PACKAGES${PYTHONPATH:+:$PYTHONPATH}"
fi

# 建表（幂等）
if [ "$SKIP_CREATE_TABLES" != "1" ]; then
  hbase shell "$PROJECT_ROOT/storage/hbase/create_tables.hbase" 2>&1 | tee -a "$LOG_FILE"
  if [ ${PIPESTATUS[0]} -ne 0 ]; then
    echo "[WARN] HBase shell 建表检查失败，继续尝试导入已存在表" | tee -a "$LOG_FILE"
  fi
else
  echo "[INFO] 已跳过 HBase shell 建表检查" | tee -a "$LOG_FILE"
fi

spark-submit \
  --conf spark.pyspark.python="$PYSPARK_PYTHON" \
  --conf spark.pyspark.driver.python="$PYSPARK_DRIVER_PYTHON" \
  --conf spark.executorEnv.PYTHONPATH="$PYTHONPATH" \
  --conf spark.yarn.appMasterEnv.PYTHONPATH="$PYTHONPATH" \
  "$PROJECT_ROOT/storage/hbase/import_hbase.py" \
  --zk-host "$ZK_HOST" \
  --zk-port "$ZK_PORT" \
  --clean "/data/clean" \
  --analysis "/data/analysis" \
  --hot "/data/hot_query" \
  --forecast "/data/forecast" \
  2>&1 | tee -a "$LOG_FILE"

if [ ${PIPESTATUS[0]} -ne 0 ]; then
    echo "HBase 导入失败（请确认已安装 happybase，且 HBase Thrift 已启动）" | tee -a "$LOG_FILE"
    exit 1
fi

echo "HBase 导入成功" | tee -a "$LOG_FILE"
exit 0
