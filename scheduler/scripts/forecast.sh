#!/bin/bash
# ============================================
# 猪肉价格分析系统 - 价格预测脚本
# ============================================

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
DATE=$(date +%Y-%m-%d)
TIME=$(date +%H%M%S)

mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/forecast_${DATE}_${TIME}.log"

echo "==========================================="
echo "开始执行价格预测任务"
echo "时间: $(date)"
echo "===========================================" | tee -a "$LOG_FILE"

HDFS_CLEAN_PATH="/data/clean"
HDFS_FORECAST_PATH="/data/forecast"
SPARK_MASTER=${SPARK_MASTER:-"local[*]"}

cd "$PROJECT_ROOT"

spark-submit \
  --master "$SPARK_MASTER" \
  "$PROJECT_ROOT/forecast/spark_forecast.py" \
  --input "$HDFS_CLEAN_PATH" \
  --output "$HDFS_FORECAST_PATH" \
  2>&1 | tee -a "$LOG_FILE"

if [ ${PIPESTATUS[0]} -ne 0 ]; then
    echo "预测任务失败" | tee -a "$LOG_FILE"
    exit 1
fi

echo "预测任务成功" | tee -a "$LOG_FILE"
exit 0
