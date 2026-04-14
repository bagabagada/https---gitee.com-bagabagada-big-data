#!/bin/bash
# ============================================
# 猪肉价格分析系统 - 数据清洗脚本
# ============================================

# 配置
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
DATE=$(date +%Y-%m-%d)
TIME=$(date +%H%M%S)

# 创建日志目录
mkdir -p "$LOG_DIR"

LOG_FILE="$LOG_DIR/etl_${DATE}_${TIME}.log"

echo "==========================================="
echo "开始执行数据清洗任务"
echo "时间: $(date)"
echo "===========================================" | tee -a "$LOG_FILE"

# HDFS 配置
# 采集输出使用 Hadoop 爬虫默认目录
HDFS_RAW_PATH="/user/hadoop/crawl_output"
HDFS_CLEAN_PATH="/data/clean"

# Spark 配置
SPARK_MASTER=${SPARK_MASTER:-"local[*]"}
SPARK_APP_NAME="PorkPriceETL"

echo "Spark Master: $SPARK_MASTER" | tee -a "$LOG_FILE"

# 进入项目目录
cd "$PROJECT_ROOT"

# 检查 HDFS 原始数据目录是否存在
echo "检查原始数据..." | tee -a "$LOG_FILE"
hdfs dfs -ls "$HDFS_RAW_PATH" 2>&1 | tee -a "$LOG_FILE"

if [ $? -ne 0 ]; then
    echo "警告: 原始数据目录不存在或为空" | tee -a "$LOG_FILE"
fi

echo "执行 Spark ETL..." | tee -a "$LOG_FILE"
spark-submit \
    --master "$SPARK_MASTER" \
    "$PROJECT_ROOT/etl/spark_etl.py" \
    --input "$HDFS_RAW_PATH/part-*" \
    --output "$HDFS_CLEAN_PATH" \
    2>&1 | tee -a "$LOG_FILE"

if [ ${PIPESTATUS[0]} -ne 0 ]; then
        echo "ETL 任务失败" | tee -a "$LOG_FILE"
        exit 1
fi

echo "ETL 任务成功，统计清洗数据量..." | tee -a "$LOG_FILE"
hdfs dfs -find "$HDFS_CLEAN_PATH" -name "*.json" | wc -l | awk '{print "清洗输出文件数: "$1}' | tee -a "$LOG_FILE"

# 如果清洗成功，删除原始数据（可选）
# hdfs dfs -rm -r -skipTrash "$HDFS_RAW_PATH/date=$(date +%Y-%m-%d)"

echo "==========================================="
echo "数据清洗任务执行完成"
echo "时间: $(date)"
echo "===========================================" | tee -a "$LOG_FILE"

exit 0