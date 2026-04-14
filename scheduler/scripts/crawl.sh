#!/bin/bash
# ============================================
# 猪肉价格分析系统 - 数据采集脚本
# ============================================

set -o pipefail

# 配置
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
DATE=$(date +%Y-%m-%d)
TIME=$(date +%H%M%S)

# 创建日志目录
mkdir -p "$LOG_DIR"

# 日志文件
LOG_FILE="$LOG_DIR/crawl_${DATE}_${TIME}.log"

CRAWL_MAX_PAGES=${CRAWL_MAX_PAGES:-${MAX_PAGES:-300}}
CRAWL_TARGET_MAP_TASKS=${CRAWL_TARGET_MAP_TASKS:-${TARGET_MAP_TASKS:-24}}
CRAWL_LINES_PER_MAP=${CRAWL_LINES_PER_MAP:-${LINES_PER_MAP:-}}

echo "==========================================="
echo "开始执行数据采集任务"
echo "时间: $(date)"
echo "===========================================" | tee -a "$LOG_FILE"

# 进入 Hadoop 爬虫目录
cd "$PROJECT_ROOT/crawler/hadoop"

# 支持通过参数或环境变量控制翻页上限
# 例如: bash crawl.sh 300 或 CRAWL_MAX_PAGES=300 bash crawl.sh
if [ -n "$1" ]; then
    CRAWL_MAX_PAGES="$1"
fi

if [ -n "$2" ]; then
    CRAWL_TARGET_MAP_TASKS="$2"
fi

if [ -n "$3" ]; then
    CRAWL_LINES_PER_MAP="$3"
fi

echo "MAX_PAGES: $CRAWL_MAX_PAGES" | tee -a "$LOG_FILE"
echo "TARGET_MAP_TASKS: $CRAWL_TARGET_MAP_TASKS" | tee -a "$LOG_FILE"
if [ -n "$CRAWL_LINES_PER_MAP" ]; then
    echo "LINES_PER_MAP: $CRAWL_LINES_PER_MAP" | tee -a "$LOG_FILE"
else
    echo "LINES_PER_MAP: 自动计算" | tee -a "$LOG_FILE"
fi

echo "执行 Hadoop 分布式爬虫" | tee -a "$LOG_FILE"
MAX_PAGES="$CRAWL_MAX_PAGES" \
TARGET_MAP_TASKS="$CRAWL_TARGET_MAP_TASKS" \
LINES_PER_MAP="$CRAWL_LINES_PER_MAP" \
bash run_crawl_job.sh 2>&1 | tee -a "$LOG_FILE"

# 检查执行结果
if [ ${PIPESTATUS[0]} -eq 0 ]; then
    echo "数据采集任务执行成功" | tee -a "$LOG_FILE"
    exit 0
else
    echo "数据采集任务执行失败" | tee -a "$LOG_FILE"
    exit 1
fi