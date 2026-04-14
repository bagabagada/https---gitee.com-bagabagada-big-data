# 分布式爬虫集群部署指南

## 环境说明

假设你有 3 台虚拟机：
- Master: 192.168.1.100 (NameNode + ResourceManager)
- Slave1: 192.168.1.101 (DataNode + NodeManager)
- Slave2: 192.168.1.102 (DataNode + NodeManager)

---

## 第一步：环境准备

### 1.1 每台机器安装 Java 和 Hadoop

```bash
# 安装 Java
sudo apt-get update
sudo apt-get install openjdk-8-jdk -y

# 下载并解压 Hadoop
wget https://archive.apache.org/dist/hadoop/common/hadoop-3.3.4/hadoop-3.3.4.tar.gz
tar -xzf hadoop-3.3.4.tar.gz -C /usr/local/

# 配置环境变量
sudo nano /etc/profile

# 添加以下内容：
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export HADOOP_HOME=/usr/local/hadoop
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

source /etc/profile
```

### 1.2 配置 Hadoop

在 Master 节点编辑 `workers` 文件：
```bash
nano $HADOOP_HOME/etc/hadoop/workers
# 添加：
slave1
slave2
```

---

## 第二步：传输代码到集群

### 2.1 从本地上传到 Master 节点

方法1：使用 SCP（Windows 使用 PowerShell 或 Xshell）
```bash
# 在本地执行
scp -r "f:/史/大数据/bigData" user@192.168.1.100:/home/user/
```

方法2：挂载共享文件夹
```bash
# 将本地文件夹设为共享，然后在虚拟机中挂载
```

### 2.2 在 Master 节点整理代码

```bash
# 登录 Master
ssh user@192.168.1.100

# 进入项目目录
cd ~/bigData/crawler/hadoop

# 给脚本添加执行权限
chmod +x *.sh
```

---

## 第三步：启动 Hadoop 集群

### 3.1 启动 HDFS 和 YARN

```bash
# 在 Master 节点执行
cd $HADOOP_HOME

# 格式化 NameNode（首次使用）
hdfs namenode -format

# 启动 HDFS
start-dfs.sh

# 启动 YARN
start-yarn.sh

# 检查进程
jps
```

应该看到：
- Master: NameNode, ResourceManager
- Slave: DataNode, NodeManager

### 3.2 验证集群

```bash
# 查看节点
hdfs dfsadmin -report

# 查看 YARN 节点
yarn node -list
```

---

## 第四步：运行分布式爬虫

### 4.1 准备种子 URL

```bash
# 创建目录
hdfs dfs -mkdir -p /user/hadoop/seed_urls

# 创建种子文件
cat > /tmp/seeds.txt << EOF
https://bj.zhue.com.cn/
EOF

# 上传到 HDFS
hdfs dfs -put /tmp/seeds.txt /user/hadoop/seed_urls/
```

### 4.2 运行爬虫作业

```bash
cd ~/bigData/crawler/hadoop

# 运行脚本
bash run_crawl_job.sh
```

### 4.3 查看运行状态

```bash
# 查看 MapReduce 作业状态
yarn application -list

# 查看作业日志
yarn logs -applicationId <application_id>
```

---

## 第五步：查看结果

```bash
# 查看输出目录
hdfs dfs -ls /user/hadoop/crawl_output/

# 查看抓取的数据
hdfs dfs -cat /user/hadoop/crawl_output/part-* | head -20

# 查看原始数据
hdfs dfs -ls /user/hadoop/raw_data/
```

---

## 常见问题

### 问题1：找不到 hadoop 命令
```bash
# 检查环境变量
echo $HADOOP_HOME
which hdfs

# 手动设置
export HADOOP_HOME=/usr/local/hadoop
export PATH=$PATH:$HADOOP_HOME/bin
```

### 问题2：DataNode 未启动
```bash
# 停止集群
stop-dfs.sh

# 删除临时文件
rm -rf /usr/local/hadoop/tmp/*

# 重新格式化
hdfs namenode -format

# 重启
start-dfs.sh
```

### 问题3：MapReduce 作业失败
```bash
# 查看日志
yarn logs -applicationId <application_id>

# 检查网络连通性
ping slave1
ping slave2
```

---

## 完整命令流程

```bash
# === 在 Master 节点执行 ===

# 1. 启动集群
cd $HADOOP_HOME
start-dfs.sh
start-yarn.sh

# 2. 验证集群
jps
hdfs dfsadmin -report
yarn node -list

# 3. 准备数据
hdfs dfs -mkdir -p /user/hadoop/seed_urls
echo "https://bj.zhue.com.cn/" | hdfs dfs -put - /user/hadoop/seed_urls/seeds.txt

# 4. 运行爬虫
cd ~/bigData/crawler/hadoop
bash run_crawl_job.sh

# 5. 查看结果
hdfs dfs -cat /user/hadoop/crawl_output/part-* | head -50
```

需要我进一步详细说明某个步骤吗？