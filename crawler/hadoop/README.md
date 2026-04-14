# Hadoop 分布式网络爬虫

基于 Hadoop MapReduce 的分布式网页抓取系统，用于采集猪肉价格数据。

## 架构

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Seed URLs  │────▶│    Map      │────▶│    Reduce   │
│   (HDFS)    │     │ (抓取/解析)  │     │  (数据聚合)  │
└─────────────┘     └─────────────┘     └─────────────┘
                                               │
                    ┌─────────────┬─────────────┴─────────────┐
                    │             │                           │
               ┌────▼────┐   ┌────▼────┐               ┌────▼────┐
               │  HDFS   │   │  HBase  │               │  HBase  │
               │(原始数据)│   │(清洗数据)│               │(分析结果)│
               └─────────┘   └─────────┘               └─────────┘
```

## 文件说明

| 文件 | 说明 |
|------|------|
| `crawl_mapper.py` | Map 任务 - 抓取网页、解析数据、提取链接 |
| `crawl_reducer.py` | Reduce 任务 - 聚合数据、去除重复 |
| `run_crawl_job.sh` | Hadoop 作业提交脚本 |
| `README.md` | 本文档 |

## 依赖

```bash
pip install requests beautifulsoup4 lxml
```

## 使用方法

### 1. 准备 Hadoop 环境

确保 Hadoop 集群已启动：
```bash
start-dfs.sh
start-yarn.sh
```

### 2. 准备种子 URL

将种子 URL 写入 HDFS：
```bash
hdfs dfs -mkdir -p /user/hadoop/seed_urls
echo "https://bj.zhue.com.cn/" | hdfs dfs -put - /user/hadoop/seed_urls/seeds.txt
```

### 3. 运行分布式爬虫

```bash
cd crawler/hadoop
bash run_crawl_job.sh
```

### 4. 查看结果

```bash
hdfs dfs -cat /user/hadoop/crawl_output/part-*
hdfs dfs -cat /user/hadoop/raw_data/part-*
```

## MapReduce 工作流程

### Map 阶段

1. 读取输入的 URL
2. 使用 requests 抓取网页
3. 解析 HTML 提取价格数据
4. 提取页面中的新链接（用于下一轮）
5. 输出: `(url, json_data)` 或 `(new_url, LINK)`

### Reduce 阶段

1. 按 URL 分组聚合数据
2. 合并同一 URL 的多次抓取结果
3. 输出最终结构化数据

## 配置说明

在 `run_crawl_job.sh` 中可配置：

- `HADOOP_HOME`: Hadoop 安装路径
- `INPUT_PATH`: 种子 URL 路径（默认: `/user/hadoop/seed_urls`）
- `OUTPUT_PATH`: 输出路径（默认: `/user/hadoop/crawl_output`）
- `RAW_DATA_PATH`: 原始数据存储路径

## 数据输出格式

```json
{
  "url": "https://bj.zhue.com.cn",
  "date": "2026-04-12",
  "province": "湖南省",
  "city":"",
  "county": "娄星区",
  "price": 8.4,
  "unit": "元/公斤",
  "crawl_time": "2026-04-12 10:00:00",
  "source": "bj.zhue.com.cn",
  "category": "生猪",
  "Classification": "内三元"
}
```

字段说明：
- `date`: 对应网页列“日期”，无法识别时写为 `未知`
- `province`: 对应网页列“省市”，仅保留源表值，不再按 URL/文本做额外保底推断
- `city`: 原始采集层不强推，允许为空；后续在 ETL 层通过省-市-区县映射表补全
- `county`: 对应网页列“报价地点”，仅保留源表值，不再做额外保底推断
- `category`: 对应 Excel/网页表头中的“产品名称”；为空但 `Classification` 能命中固定枚举时，按固定映射回填，例如 `长白母猪 -> 种母猪`、`长白公猪 -> 种公猪`
- `Classification`: 对应 Excel/网页表头中的“分类”，仅保留源表值，不再按页面文本或 URL 做保底推断
- `unit`: 对应价格列中的实际单位，当前支持 `元/公斤`、`元/斤`、`元/头`

ETL 层默认读取 `etl/reference/city_mapping.csv`，根据 `province + county -> city` 的映射规则补全城市字段。

## 注意事项

1. 抓取间隔: 代码中默认 `time.sleep(1)`，可调整
2. 合理设置 Map 任务数量以提高并行度
3. 定期清理 HDFS 中的临时数据
4. 遵守目标网站的 robots.txt 规则