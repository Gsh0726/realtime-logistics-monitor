# streaming_logistics_v3.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("logistics_streaming_v3") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

# Kafka schema（保持和 producer 一致）
schema = StructType([
    StructField("order_id", StringType()),
    StructField("buy_time", StringType()),
    StructField("ship_time", StringType()),
    StructField("promised_days", IntegerType()),
    StructField("estimated_arrival", StringType()),
    StructField("actual_arrival", StringType()),
    StructField("buyer_province", StringType()),
    StructField("buyer_city", StringType()),
    StructField("seller_province", StringType()),
    StructField("seller_city", StringType()),
    StructField("weather", StringType()),
    StructField("logistics_company", StringType()),
    StructField("event_time", StringType())
])

# 读取Kafka流
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "node1:9092") \
    .option("subscribe", "logistics_v3") \
    .option("startingOffsets", "latest") \
    .load()

# JSON解析
df = raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# 时间字段统一处理（直接解析ISO时间）
df = df.withColumn("event_ts", to_timestamp("event_time")) \
       .withColumn("ship_ts", to_timestamp("ship_time")) \
       .withColumn("estimated_ts", to_timestamp("estimated_arrival")) \
       .withColumn("actual_ts", to_timestamp("actual_arrival"))

# 基础清洗
cleaned = df \
    .filter(col("order_id").isNotNull()) \
    .filter(col("promised_days") > 0) \
    .fillna({"logistics_company": "UNKNOWN"}) \
    .withColumn("buyer_city", trim(col("buyer_city"))) \
    .withColumn("seller_city", trim(col("seller_city")))

# 是否准时
cleaned = cleaned.withColumn(
    "is_on_time",
    col("actual_ts") <= col("estimated_ts")
)

# ====== 核心：实时聚合（event time + watermark） ======

agg = cleaned \
    .withWatermark("event_ts", "1 minute") \
    .groupBy(
        window(col("event_ts"), "10 minutes"),
        col("buyer_province"),
        col("weather")
    ) \
    .agg(
        count("*").alias("total_orders"),
        sum(when(col("is_on_time"), 1).otherwise(0)).alias("on_time_orders")
    ) \
    .withColumn(
        "on_time_rate",
        col("on_time_orders") / col("total_orders")
    )

# 写入 MySQL
def write_mysql(batch_df, batch_id):
    print(f"batch {batch_id}")

    batch_df = batch_df \
        .withColumn("window_start", col("window.start")) \
        .withColumn("window_end", col("window.end")) \
        .drop("window")

    batch_df.write \
        .mode("append") \
        .format("jdbc") \
        .option("url", "jdbc:mysql://node1:3306/logistics_db") \
        .option("dbtable", "realtime_metrics") \
        .option("user", "hadoop") \
        .option("password", "hadoop") \
        .save()

query = agg.writeStream \
    .outputMode("append") \
    .foreachBatch(write_mysql) \
    .trigger(processingTime="1 minute") \
    .start()

spark.streams.awaitAnyTermination()
