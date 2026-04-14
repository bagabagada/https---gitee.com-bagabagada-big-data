#!/bin/bash
# ============================================
# 猪肉价格分析系统 - 数据分析脚本
# ============================================

# 配置
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
DATE=$(date +%Y-%m-%d)
TIME=$(date +%H%M%S)

# 创建日志目录
mkdir -p "$LOG_DIR"

LOG_FILE="$LOG_DIR/analysis_${DATE}_${TIME}.log"

echo "==========================================="
echo "开始执行数据分析任务"
echo "时间: $(date)"
echo "===========================================" | tee -a "$LOG_FILE"

# HDFS 配置
HDFS_CLEAN_PATH="/data/clean"
HDFS_ANALYSIS_PATH="/data/analysis"
HDFS_HOT_PATH="/data/hot_query"

# Spark 配置
SPARK_MASTER=${SPARK_MASTER:-"local[*]"}
SPARK_APP_NAME="PorkPriceAnalysis"

echo "Spark Master: $SPARK_MASTER" | tee -a "$LOG_FILE"

# 进入项目目录
cd "$PROJECT_ROOT"

# 检查清洗后数据
echo "检查清洗后数据..." | tee -a "$LOG_FILE"
hdfs dfs -ls "$HDFS_CLEAN_PATH" 2>&1 | tee -a "$LOG_FILE"

echo "执行 Spark 统计分析..." | tee -a "$LOG_FILE"
spark-submit \
	--master "$SPARK_MASTER" \
	"$PROJECT_ROOT/analysis/spark_analysis.py" \
	--input "$HDFS_CLEAN_PATH" \
	--analysis-output "$HDFS_ANALYSIS_PATH" \
	--hot-output "$HDFS_HOT_PATH" \
	2>&1 | tee -a "$LOG_FILE"

if [ ${PIPESTATUS[0]} -ne 0 ]; then
		echo "分析任务失败" | tee -a "$LOG_FILE"
		exit 1
fi

echo "分析任务成功" | tee -a "$LOG_FILE"

echo "==========================================="
echo "数据分析任务执行完成"
echo "时间: $(date)"
echo "===========================================" | tee -a "$LOG_FILE"

exit 0