# 实时物流数仓系统（Kafka + Spark Structured Streaming）

## 项目简介

本项目基于 Kafka + Spark Structured Streaming 构建一个实时物流数据处理与分析系统，实现从订单数据生成、实时清洗、指标计算到数据落库与可视化的完整链路。

系统模拟真实物流业务场景，对订单流数据进行实时处理，并计算准时率等核心指标，用于支持业务监控与分析。

---

## 技术架构

整体数据流如下：
数据生成（Python模拟）
↓
Kafka（消息队列）
↓
Spark Structured Streaming（实时ETL + 计算）
↓
MySQL（结果存储）
↓
BI工具（可选：FineBI / Tableau）


---

##  技术栈

- Kafka（实时数据通道）
- Spark Structured Streaming（实时计算）
- Hive（离线数仓支持）
- MySQL（结果存储）
- Python（数据生成）
- Linux + Hadoop 集群环境

---

## 项目功能

### 实时数据模拟
- 使用 Python 生成物流订单数据
- 模拟真实业务字段（下单时间、发货时间、承诺时效、天气等）
- 注入约 10% 脏数据用于ETL训练

---

### 实时数据处理（Spark Streaming）

- 从 Kafka 实时消费订单数据
- 解析 JSON 数据结构
- 进行 ETL 清洗处理：
  - 空值处理
  - 字符串清洗（trim）
  - 异常订单过滤
- 时间字段统一转换为 event time

---

### 实时指标计算

基于 event time window 进行聚合计算：

- 各省订单量统计
- 不同天气条件下订单表现分析
- 准时率计算（on_time_rate）

---

### 数据落库

- 使用 foreachBatch 将结果写入 MySQL
- 支持按窗口维度存储分析结果
- 供后续 BI 可视化使用

---

## 核心设计说明

### Event Time 处理
系统使用 event_time 作为事件时间字段，而不是处理时间，支持乱序数据处理。

### atermark 机制
通过 watermark 控制延迟数据范围，避免状态无限增长。

### Window 聚合
基于 10 分钟滑动窗口进行实时统计分析。

---

## 项目结构
## 项目结构

```text
logistics-realtime-project/
│
├── src/
│   ├── producer/
│   │   └── logistics_producer.py
│   ├── streaming/
│   │   └── streaming_logistics_v3.py
│
├── sql/
│   └── mysql_table_schema.sql
│
├── README.md
```


---

## 运行方式

### 1. 启动 Kafka
确保 Kafka 集群正常运行，并创建 topic：
logistics_v3


---

### 2. 启动数据生产端

```bash
python logistics_producer.py
```

---

### 3. 启动 Spark Streaming

```bash
spark-submit streaming_logistics_v3.py
```

---

### 总结

基于 Kafka + Spark 构建实时数据链路  
实现 event-time 语义的流式计算  
使用 watermark 处理乱序数据  
完成端到端数据流：生成 → 处理 → 存储 → 分析  
模拟真实物流业务场景  

---

### 适用场景

- 实时物流监控
- 电商订单分析
- 数据仓库实时指标计算
- 流式ETL系统设计

---

### 后续可优化方向

- 引入 Flink 进行对比实现
- 接入 Redis 做实时缓存层
- 加入 Airflow 做调度
- 增加 Kafka exactly-once 语义优化
