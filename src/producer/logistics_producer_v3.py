# logistics_producer.py

import json
import random
import time
from datetime import datetime, timedelta
from faker import Faker
from kafka import KafkaProducer

fake = Faker("zh_CN")

producer = KafkaProducer(
    bootstrap_servers=["node1:9092"],
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode("utf-8"),
    acks="all",
    retries=3
)

PROVINCE_CITY = {
    "广东省": ["广州", "深圳", "东莞", "佛山", "珠海"],
    "浙江省": ["杭州", "宁波", "温州", "嘉兴"],
    "江苏省": ["南京", "苏州", "无锡"],
    "四川省": ["成都", "绵阳"],
    "山东省": ["济南", "青岛"],
    "湖北省": ["武汉", "宜昌"],
    "河南省": ["郑州", "洛阳"]
}

WEATHERS = ["晴天", "多云", "小雨", "中雨", "大雨", "雾天"]
COMPANIES = ["顺丰", "中通", "京东物流", "圆通", "韵达"]

WEATHER_DELAY = {
    "晴天": 0.0,
    "多云": 0.1,
    "小雨": 0.3,
    "中雨": 0.5,
    "大雨": 0.8,
    "雾天": 1.0
}


def random_location():
    p = random.choice(list(PROVINCE_CITY.keys()))
    c = random.choice(PROVINCE_CITY[p])
    return p, c


def build_order():
    now = datetime.now()

    buy_time = now - timedelta(days=random.randint(0, 5))
    ship_time = buy_time + timedelta(hours=random.randint(1, 8))

    company = random.choice(COMPANIES)
    promised_days = random.randint(1, 5)

    weather = random.choice(WEATHERS)
    delay_factor = WEATHER_DELAY[weather]

    actual_days = promised_days + random.uniform(0, delay_factor * 2)

    buyer_p, buyer_c = random_location()
    seller_p, seller_c = random_location()

    record = {
        "order_id": f"ORD_{now.strftime('%Y%m%d')}_{fake.random_number(6)}",
        "buy_time": buy_time.isoformat(),
        "ship_time": ship_time.isoformat(),
        "promised_days": promised_days,
        "estimated_arrival": (ship_time + timedelta(days=promised_days)).isoformat(),
        "actual_arrival": (ship_time + timedelta(days=actual_days)).isoformat(),
        "buyer_province": buyer_p.strip(),
        "buyer_city": buyer_c.strip(),
        "seller_province": seller_p.strip(),
        "seller_city": seller_c.strip(),
        "weather": weather,
        "logistics_company": company,
        "event_time": now.isoformat()
    }

    # 控制一定比例脏数据，用于ETL训练
    if random.random() < 0.1:
        t = random.randint(1, 4)

        if t == 1:
            record["logistics_company"] = None
        elif t == 2:
            record["promised_days"] = -1
        elif t == 3:
            record["buyer_city"] = "  " + record["buyer_city"]
        elif t == 4:
            record["actual_arrival"] = "2099-01-01T00:00:00"

    return record


if __name__ == "__main__":
    print("logistics producer started...")

    while True:
        data = build_order()
        producer.send("logistics_v3", value=data)

        print(f"[SEND] {data['order_id']} | {data['weather']} | {data['logistics_company']}")
        time.sleep(random.uniform(0.5, 1.5))
