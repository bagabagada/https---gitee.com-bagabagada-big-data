#!/bin/bash
# ============================================
# Hadoop MapReduce 分布式爬虫 - 迭代抓取脚本
# ============================================

set -o pipefail

HADOOP_HOME=${HADOOP_HOME:-"/usr/local/hadoop"}
PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CRAWLER_DIR="$PROJECT_ROOT/crawler/hadoop"

INPUT_PATH="/user/hadoop/seed_urls"
OUTPUT_PATH="/user/hadoop/crawl_output"
RAW_DATA_PATH="/user/hadoop/raw_data"
RAW_CSV_PATH="/user/hadoop/raw_csv"
LINK_PATH="/user/hadoop/crawl_links"
PROFILE=${PROFILE:-small-cluster}
LINES_PER_MAP=${LINES_PER_MAP:-}
TARGET_MAP_TASKS=${TARGET_MAP_TASKS:-}
FETCH_TIMEOUT=${FETCH_TIMEOUT:-6}
FETCH_SLEEP=${FETCH_SLEEP:-0}
MAPPER_SCRIPT=${MAPPER_SCRIPT:-crawl_mapper.py}
BASE_LIST_URL=${BASE_LIST_URL:-https://bj.zhue.com.cn/search_list.php}
MAX_PAGES=${MAX_PAGES:-10000}
S_ID_LIST=${S_ID_LIST:-"19 22 20 16 18 21 51 52 53 54 55 56 10 27 36 38 42 40 43 44 45"}

if [[ -z "$TARGET_MAP_TASKS" ]]; then
    case "$PROFILE" in
        small-cluster)
            TARGET_MAP_TASKS=24
            ;;
        medium-cluster)
            TARGET_MAP_TASKS=36
            ;;
        large-cluster)
            TARGET_MAP_TASKS=60
            ;;
        *)
            TARGET_MAP_TASKS=24
            ;;
    esac
fi

LOG_DIR="$PROJECT_ROOT/logs/hadoop"
LOCAL_EXPORT_DIR="$PROJECT_ROOT/data_exports/raw_csv"
RUN_TIMESTAMP=$(date +%Y%m%d_%H%M%S)
RAW_CSV_FILENAME="crawl_raw_${RUN_TIMESTAMP}.csv"
mkdir -p "$LOG_DIR"
mkdir -p "$LOCAL_EXPORT_DIR"

echo "==========================================="
echo "Hadoop 分布式爬虫 - 迭代抓取"
echo "==========================================="
echo "运行档位: $PROFILE"
echo "目标 Mapper 数: $TARGET_MAP_TASKS"
echo "抓取超时秒数: $FETCH_TIMEOUT"
echo "抓取间隔秒数: $FETCH_SLEEP"
echo "Mapper 脚本: $MAPPER_SCRIPT"
echo "有效 s_id 列表: $S_ID_LIST"

PYTHON_CMD="python3"
if ! command -v python3 &> /dev/null; then
    PYTHON_CMD="python"
fi

fetch_list_html() {
    local url="$1"

    curl -s --compressed -m 20 \
        -A "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36" \
        "$url" 2>/dev/null | iconv -f gbk -t utf-8 2>/dev/null
}

has_price_table() {
    local html="$1"
    local header_hits
    local price_hits

    header_hits=$(echo "$html" | grep -oE '日期|省市|报价地点|产品名称|分类|价格' | wc -l)
    price_hits=$(echo "$html" | grep -oE '[0-9]+(\.[0-9]+)?[[:space:]]*元/(公斤|斤|头)' | wc -l)

    [[ "$header_hits" -ge 3 && "$price_hits" -ge 1 ]]
}

build_list_url() {
    local s_id="$1"
    local page="$2"

    if [[ -n "$s_id" ]]; then
        echo "${BASE_LIST_URL}?sort=&pid=0&s_id=${s_id}&cid=0&county_id=0&mid=&lx=&page=${page}"
        return
    fi

    if [[ "$page" -le 0 ]]; then
        echo "$BASE_LIST_URL"
    else
        echo "${BASE_LIST_URL}?page=${page}"
    fi
}

detect_max_page() {
    local s_id="$1"
    local first_url
    first_url=$(build_list_url "$s_id" 0)

    local html
    html=$(fetch_list_html "$first_url")

    if [[ -z "$html" ]]; then
        echo "-1"
        return
    fi

    local has_table=0
    if has_price_table "$html"; then
        has_table=1
    fi

    local total
    total=$(echo "$html" | grep -oP 'page=\K[0-9]+' | sort -n | tail -1)
    if [[ -n "$total" && "$total" -gt 0 ]]; then
        local page_link_count
        page_link_count=$(echo "$html" | grep -oP 'page=\d+' | wc -l)

        if [[ "$has_table" -eq 1 || "$page_link_count" -ge 3 ]]; then
            echo "$total"
            return
        fi
    fi

    if [[ "$has_table" -eq 1 ]]; then
        echo "0"
        return
    fi

    echo "-1"
}

# ========== 抓取种子URL ==========
echo ""
echo "==== 抓取种子URL ===="

SEED_FILE=$(mktemp)
> "$SEED_FILE"

TOTAL_PAGE_COUNT=0
for s_id in $S_ID_LIST; do
    max_page=$(detect_max_page "$s_id")

    if [[ "$max_page" -ge "$MAX_PAGES" ]]; then
        echo "  s_id=${s_id} 页数探测异常(${max_page})，按 0 页处理"
        max_page=-1
    fi

    if [[ "$max_page" -lt 0 ]]; then
        page_count=0
    else
        page_count=$((max_page + 1))
    fi

    TOTAL_PAGE_COUNT=$((TOTAL_PAGE_COUNT + page_count))
    echo "  s_id=${s_id} 页数: ${page_count}"

    if [[ "$max_page" -ge 0 ]]; then
        for page in $(seq 0 "$max_page"); do
            build_list_url "$s_id" "$page" >> "$SEED_FILE"
        done
    fi
done

sort -u "$SEED_FILE" -o "$SEED_FILE"

echo "  全量分页数: ${TOTAL_PAGE_COUNT}"

SEED_COUNT=$(wc -l < "$SEED_FILE")
echo "生成种子 URL 数: $SEED_COUNT"

if [[ -z "$LINES_PER_MAP" ]]; then
    LINES_PER_MAP=$(( (SEED_COUNT + TARGET_MAP_TASKS - 1) / TARGET_MAP_TASKS ))
    if [[ "$LINES_PER_MAP" -lt 1 ]]; then
        LINES_PER_MAP=1
    fi
    if [[ "$LINES_PER_MAP" -gt 60 ]]; then
        LINES_PER_MAP=60
    fi
fi

ESTIMATED_MAPS=$(( (SEED_COUNT + LINES_PER_MAP - 1) / LINES_PER_MAP ))
echo "每个 Mapper 处理 URL 数: $LINES_PER_MAP"
echo "预计 Mapper 数: $ESTIMATED_MAPS"

$HADOOP_HOME/bin/hdfs dfs -rm -r -skipTrash $INPUT_PATH 2>/dev/null
$HADOOP_HOME/bin/hdfs dfs -mkdir -p $INPUT_PATH
$HADOOP_HOME/bin/hdfs dfs -put -f "$SEED_FILE" $INPUT_PATH/
rm -f "$SEED_FILE"

run_streaming_job() {
    local mapper_script="$1"
    local lines_per_map="$2"
    local log_file="$3"
    local job_name="$4"

    $HADOOP_HOME/bin/hdfs dfs -rm -r -skipTrash $OUTPUT_PATH 2>/dev/null

    $HADOOP_HOME/bin/hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
        -D mapreduce.job.name="$job_name" \
        -D mapreduce.input.lineinputformat.linespermap=$lines_per_map \
        -files "$CRAWLER_DIR/crawl_mapper.py#crawl_mapper.py" \
        -cmdenv FETCH_TIMEOUT=$FETCH_TIMEOUT \
        -cmdenv FETCH_SLEEP=$FETCH_SLEEP \
        -cmdenv ENABLE_LINK_EXTRACTION=1 \
        -cmdenv PYTHONIOENCODING=UTF-8 \
        -cmdenv LANG=zh_CN.UTF-8 \
        -inputformat org.apache.hadoop.mapred.lib.NLineInputFormat \
        -input $INPUT_PATH \
        -output $OUTPUT_PATH \
        -mapper "$PYTHON_CMD $mapper_script" \
        -numReduceTasks 0 \
        2>&1 | tee "$log_file"

    return ${PIPESTATUS[0]}
}

export_raw_csv() {
    local local_csv_file="$LOCAL_EXPORT_DIR/$RAW_CSV_FILENAME"
    local tmp_script
    tmp_script=$(mktemp)

    cat > "$tmp_script" <<'PY'
import csv
import json
import sys

fieldnames = [
    'url',
    'date',
    'province',
    'city',
    'county',
    'price',
    'unit',
    'crawl_time',
    'source',
    'category',
    'Classification',
    'raw_json',
]

output_path = sys.argv[1]

with open(output_path, 'w', encoding='utf-8-sig', newline='') as csv_file:
    writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
    writer.writeheader()

    for raw_line in sys.stdin:
        raw_line = raw_line.rstrip('\n')
        if not raw_line:
            continue

        parts = raw_line.split('\t', 1)
        if len(parts) != 2:
            continue

        url, payload = parts
        if not url.startswith(('http://', 'https://')) or not payload.startswith('{'):
            continue

        try:
            data = json.loads(payload)
        except Exception:
            continue

        row = {
            'url': url,
            'date': data.get('date', ''),
            'province': data.get('province', ''),
            'city': data.get('city', ''),
            'county': data.get('county', ''),
            'price': data.get('price', ''),
            'unit': data.get('unit', ''),
            'crawl_time': data.get('crawl_time', ''),
            'source': data.get('source', ''),
            'category': data.get('category', ''),
            'Classification': data.get('Classification', ''),
            'raw_json': payload,
        }
        writer.writerow(row)
PY

    if $HADOOP_HOME/bin/hdfs dfs -cat $OUTPUT_PATH/part-* 2>/dev/null | "$PYTHON_CMD" "$tmp_script" "$local_csv_file"; then
        if [[ -s "$local_csv_file" ]]; then
            $HADOOP_HOME/bin/hdfs dfs -mkdir -p $RAW_CSV_PATH
            $HADOOP_HOME/bin/hdfs dfs -put -f "$local_csv_file" $RAW_CSV_PATH/
            echo "CSV 已导出到: $local_csv_file"
            echo "CSV 已上传到: $RAW_CSV_PATH/$RAW_CSV_FILENAME"
        else
            echo "警告: CSV 导出结果为空，已跳过上传"
        fi
    else
        echo "警告: 原始数据导出 CSV 失败"
    fi

    rm -f "$tmp_script"
}

ROUND1_LOG="$LOG_DIR/round1.log"
run_streaming_job "$MAPPER_SCRIPT" "$LINES_PER_MAP" "$ROUND1_LOG" "Crawler_Round1"
JOB_EXIT=$?

if [[ "$JOB_EXIT" -ne 0 ]]; then
    echo ""
    echo "Hadoop Streaming 作业失败，退出码: $JOB_EXIT"
    APP_ID=$(grep -o 'application_[0-9_]*' "$ROUND1_LOG" | tail -1)
    if [[ -n "$APP_ID" ]]; then
        echo "应用ID: $APP_ID"
        if command -v yarn >/dev/null 2>&1; then
            yarn logs -applicationId "$APP_ID" 2>/dev/null | \
                grep -E '\[FETCH_|\[EXTRACT_|\[NO_OUTPUT\]|\[MAP_ERROR\]|\[JSON_FAIL\]|\[MAPPER_|抓取失败|提取价格失败|拖取失败' | \
                tail -200
        fi
    fi
    exit "$JOB_EXIT"
fi

# 统计：严格匹配 "URL<TAB>{JSON}" 格式，避免误计调试行
ROUND1_PRICE=$($HADOOP_HOME/bin/hdfs dfs -cat $OUTPUT_PATH/part-* 2>/dev/null | grep -E '^https?://[^[:space:]]+\s+\{' | wc -l)
echo "价格数据（JSON）: $ROUND1_PRICE 条"

# 查看具体的价格数据
echo ""
echo "抓取到前10条的价格数据："
$HADOOP_HOME/bin/hdfs dfs -cat $OUTPUT_PATH/part-* 2>/dev/null | grep -E '^https?://[^[:space:]]+\s+\{' | head -10

# ========== 最终结果 ==========
echo ""
echo "==========================================="
echo "最终结果"
echo "==========================================="

# 统计最终价格数据
FINAL_PRICE=$($HADOOP_HOME/bin/hdfs dfs -cat $OUTPUT_PATH/part-* 2>/dev/null | grep -E '^https?://[^[:space:]]+\s+\{' | wc -l)
FINAL_TOTAL=$($HADOOP_HOME/bin/hdfs dfs -cat $OUTPUT_PATH/part-* 2>/dev/null | wc -l)

echo ""
echo "统计："
echo "  总输出行数: $FINAL_TOTAL"
echo "  价格数据（JSON）: $FINAL_PRICE 条"

if [ $FINAL_PRICE -gt 0 ]; then
    echo ""

    # 保存
    $HADOOP_HOME/bin/hdfs dfs -mkdir -p $RAW_DATA_PATH
    $HADOOP_HOME/bin/hdfs dfs -cp $OUTPUT_PATH/part-* $RAW_DATA_PATH/ 2>/dev/null
    export_raw_csv
    echo ""
    echo "数据已保存到: $RAW_DATA_PATH"
else
    echo ""
    echo "检测到价格数据为 0，开始输出 Yarn 任务诊断日志..."
    APP_ID=$(grep -o 'application_[0-9_]*' "$LOG_DIR/round1.log" | tail -1)
    if [[ -n "$APP_ID" ]]; then
        echo "应用ID: $APP_ID"
        if command -v yarn >/dev/null 2>&1; then
            yarn logs -applicationId "$APP_ID" 2>/dev/null | \
                grep -E '\[FETCH_|\[EXTRACT_|\[NO_OUTPUT\]|\[MAP_ERROR\]|\[JSON_FAIL\]|\[MAPPER_|抓取失败|提取价格失败|拖取失败' | \
                tail -200
        else
            echo "未找到 yarn 命令，无法自动导出容器日志。"
        fi
    else
        echo "未能从 round1.log 解析 applicationId。"
    fi
fi

echo ""
echo "==========================================="
echo "完成"
echo "==========================================="