#!/bin/bash
# ============================================
# 猪肉价格分析系统 - 完整流程脚本
# 执行采集 -> 清洗 -> 分析 -> 预测 -> HBase导入 完整链路
# ============================================

# 配置
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
DATE=$(date +%Y-%m-%d)
TIME=$(date +%H%M%S)
CRAWL_MAX_PAGES=${CRAWL_MAX_PAGES:-300}
CRAWL_TARGET_MAP_TASKS=${CRAWL_TARGET_MAP_TASKS:-24}
CRAWL_LINES_PER_MAP=${CRAWL_LINES_PER_MAP:-}
RUN_VERIFY=${RUN_VERIFY:-1}

# 创建日志目录
mkdir -p "$LOG_DIR"

LOG_FILE="$LOG_DIR/run_all_${DATE}_${TIME}.log"

# 任务状态
CRAWL_STATUS=0
ETL_STATUS=0
ANALYSIS_STATUS=0
FORECAST_STATUS=0
HBASE_STATUS=0
VERIFY_STATUS=0

log_step() {
    echo "" | tee -a "$LOG_FILE"
    echo "===========================================" | tee -a "$LOG_FILE"
    echo "$1" | tee -a "$LOG_FILE"
    echo "===========================================" | tee -a "$LOG_FILE"
}

log_step "开始执行猪肉价格分析完整流程"
echo "开始时间: $(date)" | tee -a "$LOG_FILE"
echo "采集参数: MAX_PAGES=$CRAWL_MAX_PAGES TARGET_MAP_TASKS=$CRAWL_TARGET_MAP_TASKS LINES_PER_MAP=${CRAWL_LINES_PER_MAP:-auto}" | tee -a "$LOG_FILE"

# 第一步：数据采集
log_step "步骤 1/6: 执行数据采集"
CRAWL_MAX_PAGES="$CRAWL_MAX_PAGES" \
CRAWL_TARGET_MAP_TASKS="$CRAWL_TARGET_MAP_TASKS" \
CRAWL_LINES_PER_MAP="$CRAWL_LINES_PER_MAP" \
bash "$SCRIPT_DIR/crawl.sh" >> "$LOG_FILE" 2>&1
CRAWL_STATUS=$?
echo "采集任务状态: $CRAWL_STATUS" | tee -a "$LOG_FILE"

if [ $CRAWL_STATUS -ne 0 ]; then
    echo "警告: 数据采集失败，继续执行后续步骤" | tee -a "$LOG_FILE"
fi

# 第二步：数据清洗
log_step "步骤 2/6: 执行数据清洗"
bash "$SCRIPT_DIR/etl.sh" >> "$LOG_FILE" 2>&1
ETL_STATUS=$?
echo "清洗任务状态: $ETL_STATUS" | tee -a "$LOG_FILE"

if [ $ETL_STATUS -ne 0 ]; then
    echo "警告: 数据清洗失败，继续执行后续步骤" | tee -a "$LOG_FILE"
fi

# 第三步：数据分析
log_step "步骤 3/6: 执行数据分析"
bash "$SCRIPT_DIR/analysis.sh" >> "$LOG_FILE" 2>&1
ANALYSIS_STATUS=$?
echo "分析任务状态: $ANALYSIS_STATUS" | tee -a "$LOG_FILE"

if [ $ANALYSIS_STATUS -ne 0 ]; then
    echo "警告: 数据分析失败，继续执行后续步骤" | tee -a "$LOG_FILE"
fi

# 第四步：预测任务
log_step "步骤 4/6: 执行价格预测"
bash "$SCRIPT_DIR/forecast.sh" >> "$LOG_FILE" 2>&1
FORECAST_STATUS=$?
echo "预测任务状态: $FORECAST_STATUS" | tee -a "$LOG_FILE"

if [ $FORECAST_STATUS -ne 0 ]; then
    echo "警告: 预测任务失败，继续执行后续步骤" | tee -a "$LOG_FILE"
fi

# 第五步：导入 HBase
log_step "步骤 5/6: 导入 HBase"
bash "$SCRIPT_DIR/hbase_import.sh" >> "$LOG_FILE" 2>&1
HBASE_STATUS=$?
echo "HBase 导入状态: $HBASE_STATUS" | tee -a "$LOG_FILE"

if [ $HBASE_STATUS -ne 0 ]; then
    echo "警告: HBase 导入失败" | tee -a "$LOG_FILE"
fi

# 第六步：验收统计
if [ "$RUN_VERIFY" = "1" ]; then
    log_step "步骤 6/6: 执行验收统计"
    bash "$SCRIPT_DIR/verify.sh" >> "$LOG_FILE" 2>&1
    VERIFY_STATUS=$?
    echo "验收统计状态: $VERIFY_STATUS" | tee -a "$LOG_FILE"
    if [ $VERIFY_STATUS -ne 0 ]; then
        echo "警告: 验收统计失败" | tee -a "$LOG_FILE"
    fi
fi

# 总结
log_step "流程执行完成"
echo "结束时间: $(date)" | tee -a "$LOG_FILE"

echo ""
echo "任务执行总结:" | tee -a "$LOG_FILE"
echo "  - 数据采集: $([ $CRAWL_STATUS -eq 0 ] && echo '成功' || echo '失败')" | tee -a "$LOG_FILE"
echo "  - 数据清洗: $([ $ETL_STATUS -eq 0 ] && echo '成功' || echo '失败')" | tee -a "$LOG_FILE"
echo "  - 数据分析: $([ $ANALYSIS_STATUS -eq 0 ] && echo '成功' || echo '失败')" | tee -a "$LOG_FILE"
echo "  - 价格预测: $([ $FORECAST_STATUS -eq 0 ] && echo '成功' || echo '失败')" | tee -a "$LOG_FILE"
echo "  - HBase导入: $([ $HBASE_STATUS -eq 0 ] && echo '成功' || echo '失败')" | tee -a "$LOG_FILE"
if [ "$RUN_VERIFY" = "1" ]; then
echo "  - 验收统计: $([ $VERIFY_STATUS -eq 0 ] && echo '成功' || echo '失败')" | tee -a "$LOG_FILE"
fi
echo "" | tee -a "$LOG_FILE"
echo "日志文件: $LOG_FILE" | tee -a "$LOG_FILE"

# 发送邮件通知（可选）
# if [ -f /usr/bin/mail ]; then
#     mail -s "猪肉价格分析任务完成" admin@example.com < "$LOG_FILE"
# fi

if [ $CRAWL_STATUS -ne 0 ] || [ $ETL_STATUS -ne 0 ] || [ $ANALYSIS_STATUS -ne 0 ] || [ $FORECAST_STATUS -ne 0 ] || [ $HBASE_STATUS -ne 0 ] || { [ "$RUN_VERIFY" = "1" ] && [ $VERIFY_STATUS -ne 0 ]; }; then
    exit 1
fi

exit 0