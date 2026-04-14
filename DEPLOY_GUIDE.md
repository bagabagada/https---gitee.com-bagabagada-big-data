# 猪肉价格分析系统 - 完整部署指南

## 一、整体架构

```
┌─────────────────────────────────────────────────────────────────────┐
│                         你的虚拟机集群                              │
│                                                                 │
│   ┌──────────────┐    ┌──────────────┐    ┌──────────────┐       │
│   │   Master     │    │   Slave1     │    │   Slave2     │       │
│   │ 192.168.1.100│    │ 192.168.1.101│    │ 192.168.1.102│       │
│   │              │    │              │    │              │       │
│   │ NameNode     │    │ DataNode     │    │ DataNode     │       │
│   │ ResourceMgr  │    │ NodeManager  │    │ NodeManager  │       │
│   │ HBase Master │    │              │    │              │       │
│   └──────────────┘    └──────────────┘    └──────────────┘       │
│                                                                 │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 二、工作流程图

```
┌─────────────────────────────────────────────────────────────────────────┐
│                              工作流程                                   │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  步骤1: 上传代码        步骤2: 启动集群      步骤3: 运行爬虫            │
│  ┌─────────────┐       ┌─────────────┐    ┌─────────────┐            │
│  │ 本地文件     │ ──▶  │ Hadoop 集群  │ ──▶ │ 抓取数据    │            │
│  │ scp/共享文件夹│       │ start-dfs   │    │ hadoop jar  │            │
│  └─────────────┘       └─────────────┘    └─────────────┘            │
│                                           │                            │
│                                           ▼                            │
│  步骤6: 查看结果        步骤5: Web展示      步骤4: 数据分析             │
│  ┌─────────────┐       ┌─────────────┐    ┌─────────────┐            │
│  │ HDFS 数据   │ ◀───  │ Vue 前端     │ ◀──  │ Spark 任务  │            │
│  │ hdfs dfs -cat│       │ 浏览器访问   │     │ spark-submit│            │
│  └─────────────┘       └─────────────┘    └─────────────┘            │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 三、详细步骤

### 第一阶段：准备工作（本地操作）

#### 1.1 整理项目文件

项目结构如下，复制 `bigData` 文件夹到集群：

```
bigData/
├── crawler/          # 爬虫模块
│   ├── hadoop/       # Hadoop 分布式爬虫
│   │   ├── crawl_mapper.py
│   │   ├── crawl_reducer.py
│   │   ├── run_crawl_job.sh
│   │   └── README.md
│   ├── main.py       # 单机版爬虫（备用）
│   └── requirements.txt
│
├── docs/             # 文档
│   ├── 需求分析.md
│   ├── 总体设计.md
│   └── 数据库与表设计.md
│
├── storage/          # 存储配置
│   └── hdfs/
│
├── web/              # Web 模块
│   ├── backend/     # Spring Boot 后端
│   └── frontend/     # Vue 前端
│
└── scheduler/        # 调度模块
    ├── scripts/
    │   ├── crawl.sh
    │   ├── etl.sh
    │   ├── analysis.sh
    │   └── run_all.sh
    └── crontab
```

---

### 第二阶段：部署到集群（Master 节点操作）

#### 2.1 上传代码到 Master 节点

**方法 A：使用 SCP（推荐）**

```powershell
# 在 Windows PowerShell 中执行
scp -r "f:\史\大数据\bigData" user@192.168.1.100:/home/user/
```

**方法 B：使用共享文件夹**

1. 在虚拟机中设置共享文件夹
2. 将 `bigData` 复制到 `/home/user/` 目录

#### 2.2 登录 Master 节点

```bash
ssh user@192.168.1.100

# 进入项目目录
cd ~/bigData
```

---

### 第三阶段：启动 Hadoop 集群

#### 3.1 启动 HDFS 和 YARN

```bash
# 进入 Hadoop 目录
cd $HADOOP_HOME

# 启动 HDFS（namenode + datanode）
start-dfs.sh

# 启动 YARN（resourcemanager + nodemanager）
start-yarn.sh
```

#### 3.2 检查集群状态

```bash
# 在 Master 检查进程
jps

# 预期输出：
# 2684 NameNode
# 3202 ResourceManager
# 2786 SecondaryNameNode

# 检查 DataNode（Slave 节点）
ssh user@192.168.1.101 jps
# 预期：DataNode, NodeManager
```

#### 3.3 验证集群

```bash
# 查看节点列表
hdfs dfsadmin -report
# 预期：显示 3 个活着的 DataNode

yarn node -list
# 预期：显示 3 个活着的 NodeManager
```

---

### 第四阶段：运行分布式爬虫

#### 4.1 准备种子 URL

```bash
# 创建 HDFS 目录
hdfs dfs -mkdir -p /user/hadoop/seed_urls

# 创建种子文件并上传
cat > /tmp/seeds.txt << 'EOF'
https://bj.zhue.com.cn/
EOF

hdfs dfs -put /tmp/seeds.txt /user/hadoop/seed_urls/
```

#### 4.2 运行爬虫作业

```bash
cd ~/bigData/crawler/hadoop

# 给脚本执行权限
chmod +x run_crawl_job.sh

# 运行
bash run_crawl_job.sh
```

#### 4.3 查看运行状态

```bash
# 查看 YARN 应用
yarn application -list

# 查看应用日志（如果失败）
yarn logs -applicationId <application_id>
```

#### 4.4 查看抓取结果

```bash
# 查看输出目录
hdfs dfs -ls /user/hadoop/crawl_output/

# 查看数据
hdfs dfs -cat /user/hadoop/crawl_output/part-* | head -20
```

---

### 第五阶段：数据清洗和分析（可选）

#### 5.1 数据清洗（Spark ETL）

```bash
cd ~/bigData/scheduler/scripts

# 运行清洗任务
bash etl.sh
```

#### 5.2 数据分析（Spark）

```bash
cd ~/bigData/scheduler/scripts

# 运行分析任务
bash analysis.sh
```

---

### 第六阶段：Web 展示（可选）

#### 6.1 启动 Spring Boot 后端

```bash
cd ~/bigData/web/backend

# 编译
mvn clean package -DskipTests

# 启动
java -jar target/pork-price-analysis-1.0.0.jar
```

#### 6.2 启动 Vue 前端

```bash
cd ~/bigData/web/frontend

# 安装依赖
npm install

# 启动开发服务器
npm run dev
```

#### 6.3 访问 Web 界面

```
浏览器打开：http://192.168.1.100:3000
```

---

## 四、完整命令清单

```bash
# ============================================
# 在 Master 节点执行的所有命令
# ============================================

# ===== 1. 启动集群 =====
cd $HADOOP_HOME
start-dfs.sh
start-yarn.sh
jps

# ===== 2. 准备数据 =====
hdfs dfs -mkdir -p /user/hadoop/seed_urls
echo -e "https://bj.zhue.com.cn/\nhttps://www.zhue.com.cn/" | hdfs dfs -put - /user/hadoop/seed_urls/seeds.txt
hdfs dfs -ls /user/hadoop/seed_urls/

# ===== 3. 运行爬虫 =====
cd ~/bigData/crawler/hadoop
bash run_crawl_job.sh

# ===== 4. 查看结果 =====
hdfs dfs -ls /user/hadoop/crawl_output/
hdfs dfs -cat /user/hadoop/crawl_output/part-* | head -50

# ===== 5. 查看集群状态 =====
hdfs dfsadmin -report
yarn node -list
```

---

## 五、常见问题

### Q1: jps 显示不了进程？

```bash
# 检查 JAVA_HOME
echo $JAVA_HOME
# 如果为空，配置：
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
```

### Q2: DataNode 启动失败？

```bash
# 停止集群
stop-dfs.sh

# 删除临时目录
rm -rf $HADOOP_HOME/tmp/*

# 重新格式化
hdfs namenode -format

# 重启
start-dfs.sh
```

### Q3: MapReduce 作业失败？

```bash
# 查看详细日志
yarn logs -applicationId <application_id>

# 检查网络
ping slave1
ping slave2
```

---

## 六、文件位置汇总

| 操作 | 文件位置 |
|------|----------|
| 爬虫作业 | `~/bigData/crawler/hadoop/run_crawl_job.sh` |
| 爬虫代码 | `~/bigData/crawler/hadoop/crawl_mapper.py` |
| 清洗脚本 | `~/bigData/scheduler/scripts/etl.sh` |
| 分析脚本 | `~/bigData/scheduler/scripts/analysis.sh` |
| HBase 导入脚本 | `~/bigData/scheduler/scripts/hbase_import.sh` |
| 验收脚本 | `~/bigData/scheduler/scripts/verify.sh` |
| HBase 写入程序 | `~/bigData/storage/hbase/import_hbase.py` |
| 预测脚本 | `~/bigData/forecast/spark_forecast.py` |
| 文档 | `~/bigData/docs/` |

---

## 七、最终验收留档（2026-04-13 已验证通过）

本节记录本次在真实集群上的最终验收结果，作为结题留档。以下内容对应实际跑通的集群环境、脚本入口、日志文件和验收结论。

### 7.1 验收环境

- Master：`hadoop101`
- RegionServer：`hadoop102`、`hadoop103`
- 项目目录：`/root/export/servers/bigData`
- Hadoop：`/root/export/servers/hadoop-3.2.0`
- Spark：`/root/export/servers/spark-2.4.3-bin-hadoop2.7`
- HBase：`/root/export/servers/hbase-2.2.7`
- ZooKeeper：`/root/export/servers/apache-zookeeper-3.5.8-bin`
- Python：`/usr/bin/python3`
- HBase Thrift 端口：`9090`

验收通过时的关键进程状态如下：

- `hadoop101`：`QuorumPeerMain`、`HMaster`、`ThriftServer`
- `hadoop102`：`QuorumPeerMain`、`HRegionServer`
- `hadoop103`：`QuorumPeerMain`、`HRegionServer`

### 7.2 本次留档的关键脚本

#### 1. HBase 导入入口

文件：`/root/export/servers/bigData/scheduler/scripts/hbase_import.sh`

作用：

- 统一设置 `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON`
- 自动补齐 Python `site-packages` 并向 Spark 进程传递 `PYTHONPATH`
- 支持 `SKIP_CREATE_TABLES=1`，避免 HBase shell 建表检查在不稳定时阻断导入
- 调用 `storage/hbase/import_hbase.py` 完成四张业务表导入
- 自动生成导入日志到 `logs/hbase_import_*.log`

#### 2. 最终验收入口

文件：`/root/export/servers/bigData/scheduler/scripts/verify.sh`

作用：

- 使用 Spark 统计 HDFS 中的 `raw / clean / analysis / forecast`
- 从最近一次成功导入日志读取导入摘要
- 使用 Python + HappyBase 统计 HBase 行数，不再依赖 `hbase shell count`
- 自动回退到显式 Hadoop 路径，避免非交互 shell 下 `hdfs` 命令丢失
- 自动生成验收日志到 `logs/verify_*.log`

#### 3. HBase 实际写入程序

文件：`/root/export/servers/bigData/storage/hbase/import_hbase.py`

本次通过验收的关键实现如下：

- 先完成 Spark 数据读取，再建立 HappyBase 连接，避免长时间预连接失效
- 每 200 条记录重连一次，单条写入失败自动重试 3 次
- 显式关闭 `thriftpy2` 的 Cython 传输分支，避免 Spark 环境下 `cybuffered` 扩展加载失败
- `clean_detail` 的 HBase rowkey 使用 `category + Classification + province + city + county + date + price + priceType + source` 的哈希
- `forecast` 的 HBase rowkey 使用 `category + Classification + province + city + county + date + modelType` 的哈希

这样处理后，`clean_detail` 与 `forecast` 的覆盖问题已经被消除。

#### 4. 与 rowkey 一致的上游产出脚本

文件：

- `~/bigData/etl/spark_etl.py`
- `~/bigData/forecast/spark_forecast.py`

本次验收对应的规则为：

- `clean` 数据的 `id` 已纳入 `price`、`priceType`
- `forecast` 数据的 `id` 已纳入 `modelType`

### 7.3 验收执行命令

以下命令为本次通过验收时实际使用的命令模板。

#### 1. HBase 导入

```bash
ssh root@hadoop101 '
    export PATH=/root/export/servers/spark-2.4.3-bin-hadoop2.7/bin:$PATH
    export PYSPARK_PYTHON=/usr/bin/python3
    export PYSPARK_DRIVER_PYTHON=/usr/bin/python3
    export SKIP_CREATE_TABLES=1
    /bin/bash /root/export/servers/bigData/scheduler/scripts/hbase_import.sh
'
```

#### 2. 最终验收

```bash
ssh root@hadoop101 '
    export PATH=/root/export/servers/hadoop-3.2.0/bin:/root/export/servers/spark-2.4.3-bin-hadoop2.7/bin:/root/export/servers/hbase-2.2.7/bin:$PATH
    export PYSPARK_PYTHON=/usr/bin/python3
    export PYSPARK_DRIVER_PYTHON=/usr/bin/python3
    /bin/bash /root/export/servers/bigData/scheduler/scripts/verify.sh
'
```

### 7.4 最终留档日志

本次通过验收的最终日志文件如下：

- 初次通过留档：
    - HBase 导入日志：`/root/export/servers/bigData/logs/hbase_import_2026-04-13_231613.log`
    - 最终验收日志：`/root/export/servers/bigData/logs/verify_2026-04-13_231936.log`
- 一键修复后最新复验留档：
    - HBase 导入日志：`/root/export/servers/bigData/logs/hbase_import_2026-04-14_003304.log`
    - 最终验收日志：`/root/export/servers/bigData/logs/verify_2026-04-14_003525.log`

### 7.5 最终验收结果

#### HDFS 数据统计

- `raw(JSON) = 1`
- `clean = 3527`
- `analysis = 378`
- `forecast = 133`

#### HBase 数据统计

- `clean_detail = 3527`
- `hot_query = 479`
- `analysis = 378`
- `forecast = 133`

#### 一致性校验

- `HBase clean_detail 与最近导入条数一致：PASS`
- `HBase forecast 与最近导入条数一致：PASS`
- `pork_price:analysis` 中旧列 `stat:yield` 已清除：PASS

#### 结论

截至 `2026-04-14 00:36:17 CST`，`hbase_import.sh` 已在当前集群环境下恢复为可一键成功执行，且最新 HBase 导入与最终验收全部通过，可以作为本项目集群部署、复验与最终验收的正式留档结果。

### 7.6 复验建议

如需复验，建议严格按以下顺序执行：

1. 先确认 ZooKeeper、HBase Master、RegionServer、ThriftServer 全部在线。
2. 再执行 `scheduler/scripts/hbase_import.sh`。
3. 导入成功后执行 `scheduler/scripts/verify.sh`。
4. 以 `logs/hbase_import_*.log` 和 `logs/verify_*.log` 作为唯一留档依据。