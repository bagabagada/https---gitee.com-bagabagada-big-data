# HDFS 目录配置

## 数据目录结构

### 原始数据
```
/data/raw/
  /source=zhue/          # 按数据来源分区
    /date=2024-01-01/
      part-00000.json
    /date=2024-01-02/
      part-00000.json
  /source=zhue/
  /source=other/
```

### 清洗后数据
```
/data/clean/
  /category=pork/
    /province=北京/
      /date=2024-01-01/
        part-00000.parquet
    /province=上海/
```

### 分析结果
```
/data/analysis/
  /daily/                # 每日统计
  /monthly/              # 月度统计
  /yearly/               # 年度统计
```

### 预测结果
```
/data/forecast/
  /baseline/             # 基线预测
  /regression/           # 回归预测
```

## 权限配置

```bash
# 创建目录
hdfs dfs -mkdir -p /data/raw/source=zhue
hdfs dfs -mkdir -p /data/clean/category=pork
hdfs dfs -mkdir -p /data/analysis/daily
hdfs dfs -mkdir -p /data/analysis/monthly
hdfs dfs -mkdir -p /data/forecast/baseline

# 设置权限
hdfs dfs -chmod -R 755 /data
```

## 文件格式

| 数据类型 | 格式 | 压缩 |
|----------|------|------|
| 原始数据 | JSON | gzip |
| 清洗数据 | Parquet | snappy |
| 分析结果 | Parquet | snappy |
| 预测结果 | JSON | gzip |