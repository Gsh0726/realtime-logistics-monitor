#!/bin/bash

echo "启动Kafka Producer..."
python3 src/producer/logistics_producer.py &
sleep 3

echo "启动Spark Streaming..."
spark-submit src/streaming/streaming_logistics_v3.py
