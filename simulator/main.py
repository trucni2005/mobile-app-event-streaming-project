import asyncio
import json
import os
import random
import string
import uuid
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta, timezone

import psycopg2
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastapi import FastAPI

# 2 luồng theo bản chất dữ liệu:
# - Log (install, ad_revenue): ghi 1 lần, backend không đọc lại -> gửi thẳng Kafka
# - Subscription: trạng thái backend cần (còn premium không?) -> Postgres là nguồn sự thật, Debezium CDC ra Kafka

DB_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": os.getenv("PG_PORT", "5432"),
    "dbname": os.getenv("PG_DATABASE", "postgres"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "postgres"),
}

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
KAFKA_EVENT_TOPIC = os.getenv("KAFKA_EVENT_TOPIC", "mobile-app.event")

NETWORKS = ["Facebook", "Google Ads", "TikTok", "AppLovin", "Unity Ads"]
CAMPAIGNS = ["campaign_a", "campaign_b", "campaign_c", "campaign_d"]
ADGROUPS = ["adgroup_a", "adgroup_b", "adgroup_c"]
CREATIVES = ["creative_a", "creative_b", "creative_c"]
STORES = ["com.example.example1", "com.example.example2", "com.example.example3"]
APP_NAMES = {"com.example.example1": "Example One", "com.example.example2": "Example Two", "com.example.example3": "Example Three"}
COUNTRIES = ["VN", "US", "SG", "JP", "TH"]
APP_VERSIONS = ["1.0.0", "1.1.0", "1.2.3", "2.0.0"]
CURRENCIES = ["USD"]
AD_REVENUE_NETWORKS = ["AdMob", "Facebook Audience Network", "AppLovin", "Unity Ads"]
AD_REVENUE_PLACEMENTS = ["banner", "interstitial", "rewarded", "native"]
AD_REVENUE_UNITS = ["unit_a", "unit_b", "unit_c"]

PLATFORMS = ["ios", "android"]
ENVIRONMENTS = ["sandbox", "production"]
SDK_VERSIONS = ["4.29.0", "4.33.1", "4.38.0", "5.0.1"]
OS_VERSIONS_BY_PLATFORM = {
    "ios": ["15.0", "16.2", "17.1", "18.0"],
    "android": ["11", "12", "13", "14"],
}
DEVICE_TYPES = ["phone", "tablet"]
DEVICE_MODELS_BY_PLATFORM = {
    "ios": ["iPhone14,2", "iPhone15,3", "iPad13,1"],
    "android": ["Pixel 7", "Pixel 8", "SM-G991B", "SM-S911B"],
}
LANGUAGES = ["en", "vi", "ja", "th", "zh"]
COUNTRY_SUBDIVISIONS = ["01", "02", "03", "04", "05"]
CITIES = ["Ho Chi Minh City", "Hanoi", "Singapore", "Tokyo", "Bangkok", "New York"]
TIMEZONES = ["Asia/Ho_Chi_Minh", "Asia/Singapore", "Asia/Tokyo", "Asia/Bangkok", "America/New_York"]
AD_MEDIATION_PLATFORMS = ["AdMob", "MAX", "LevelPlay", "TopOn"]
SUBSCRIPTION_SALES_REGIONS = ["US", "VN", "SG", "JP", "TH"]
SUBSCRIPTION_PRODUCTS = {
    "sub_weekly": {"period_days": 7, "price": 2.99},
    "sub_monthly": {"period_days": 30, "price": 9.99},
    "sub_yearly": {"period_days": 365, "price": 59.99},
}

# Thời gian của subscription bị nén: 1 ngày = 8 giây, gói tuần renew sau ~1 phút
SIM_SECONDS_PER_DAY = 8
BILLING_RETRY_DAYS = 7         # store thử trừ tiền lại trong 7 ngày rồi mới cho hết hạn
SUBSCRIBE_RATE = 0.1           # tỉ lệ user mua gói sau khi cài app
BILLING_FAIL_RATE = 0.15       # tỉ lệ trừ tiền lỗi khi tới kỳ renew
CANCEL_RATE = 0.2              # mỗi vòng: xác suất 1 user tắt auto-renew
RECOVER_RATE = 0.3             # mỗi vòng: xác suất 1 gói đang billing_retry trừ tiền lại thành công

# ---------- Avro schema của log event: contract giữa app (producer) và data team ----------
# Subject mobile-app.event-value giữ compatibility mặc định BACKWARD: đổi schema phá vỡ consumer thì bị từ chối
TIMESTAMP = {"type": "long", "logicalType": "timestamp-millis"}
EVENT_STRING_FIELDS = [
    "app_token", "store_id", "app_name", "app_version", "platform", "environment", "sdk_version",
    "os_name", "os_version", "device_type", "device_model", "language", "country", "country_subdivision",
    "city", "timezone", "adid", "gps_adid", "idfa", "idfv", "tracker", "tracker_name", "network_name",
    "campaign_name", "adgroup_name", "creative_name", "event", "event_name", "currency", "reporting_currency",
    "ad_mediation_platform", "ad_revenue_network", "ad_revenue_placement", "ad_revenue_unit",
]
EVENT_DOUBLE_FIELDS = ["revenue_float", "reporting_revenue", "ad_impressions_count"]
EVENT_TIMESTAMP_FIELDS = ["installed_at", "click_time", "impression_time", "engagement_time"]
EVENT_BOOLEAN_FIELDS = ["impression_based", "is_organic"]


def nullable(name, avro_type):
    return {"name": name, "type": ["null", avro_type], "default": None}


EVENT_SCHEMA = {
    "type": "record",
    "name": "Event",
    "namespace": "mobile_app",
    "fields": [
        {"name": "event_id", "type": "string"},     # uuid do client sinh: khoá dedup ở silver
        {"name": "activity_kind", "type": "string"},
        {"name": "created_at", "type": TIMESTAMP},  # thời điểm event xảy ra trên thiết bị
        *[nullable(f, "string") for f in EVENT_STRING_FIELDS],
        *[nullable(f, "double") for f in EVENT_DOUBLE_FIELDS],
        *[nullable(f, TIMESTAMP) for f in EVENT_TIMESTAMP_FIELDS],
        *[nullable(f, "boolean") for f in EVENT_BOOLEAN_FIELDS],
    ],
}

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "acks": "all",                 # đủ min.insync.replicas (2) ghi xong mới coi là gửi thành công
    "enable.idempotence": True,    # producer retry không sinh message trùng trong Kafka
})
# Lần đầu serialize thì đăng ký schema lên Schema Registry, sau đó dùng schema id đã cache
event_serializer = AvroSerializer(SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL}), json.dumps(EVENT_SCHEMA))


@asynccontextmanager
async def lifespan(_: FastAPI):
    task = asyncio.create_task(event_loop())
    yield
    task.cancel()
    producer.flush(10)  # gửi nốt event còn trong buffer trước khi tắt


app = FastAPI(title="Mobile App Event Simulator", lifespan=lifespan)


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


@contextmanager
def transaction():
    conn = get_connection()
    try:
        with conn:  # thoát block thì commit, lỗi thì rollback
            with conn.cursor() as cur:
                yield cur
    finally:
        conn.close()


def random_id_string(prefix: str, length: int = 8) -> str:
    suffix = "".join(random.choices(string.ascii_lowercase + string.digits, k=length))
    return f"{prefix}_{suffix}"


def random_timestamp_before(dt, max_days_before=30):
    return dt - timedelta(seconds=random.uniform(0, max_days_before * 86400))


def sim_days(days):
    return timedelta(seconds=days * SIM_SECONDS_PER_DAY)


def random_tracker_attrs():
    store_id = random.choice(STORES)
    platform = random.choice(PLATFORMS)
    return {
        "app_token": random_id_string("app", 12),
        "store_id": store_id,
        "app_name": APP_NAMES[store_id],
        "app_version": random.choice(APP_VERSIONS),
        "platform": platform,
        "environment": random.choice(ENVIRONMENTS),
        "sdk_version": random.choice(SDK_VERSIONS),
        "os_name": platform,
        "os_version": random.choice(OS_VERSIONS_BY_PLATFORM[platform]),
        "device_type": random.choice(DEVICE_TYPES),
        "device_model": random.choice(DEVICE_MODELS_BY_PLATFORM[platform]),
        "language": random.choice(LANGUAGES),
        "country": random.choice(COUNTRIES),
        "country_subdivision": random.choice(COUNTRY_SUBDIVISIONS),
        "city": random.choice(CITIES),
        "timezone": random.choice(TIMEZONES),
        "tracker_name": random_id_string("trk"),
        "network_name": random.choice(NETWORKS),
        "campaign_name": random.choice(CAMPAIGNS),
        "adgroup_name": random.choice(ADGROUPS),
        "creative_name": random.choice(CREATIVES),
    }


# ---------- Luồng 1: log event -> Kafka ----------

def on_delivery(err, msg):
    if err is not None:
        print(f"delivery failed: {err}")


def send_event(activity_kind, attrs, adid, extra):
    event = {
        "event_id": str(uuid.uuid4()),
        "activity_kind": activity_kind,
        "created_at": datetime.now(timezone.utc),
        "adid": adid,
        "gps_adid": adid,
        "tracker": attrs["tracker_name"],
        **attrs,
        **extra,
    }
    producer.produce(
        KAFKA_EVENT_TOPIC,
        key=adid,  # cùng thiết bị -> cùng partition -> giữ thứ tự event của 1 user
        value=event_serializer(event, SerializationContext(KAFKA_EVENT_TOPIC, MessageField.VALUE)),
        on_delivery=on_delivery,
    )
    producer.poll(0)  # chạy callback của các message đã gửi xong, không chờ
    return event["event_id"]


def send_install(attrs, adid):
    now = datetime.now(timezone.utc)
    return send_event("install", attrs, adid, extra={
        "event": "install",
        "event_name": "Install",
        "installed_at": now,
        "click_time": random_timestamp_before(now, max_days_before=7) if random.random() < 0.7 else None,
        "impression_time": random_timestamp_before(now, max_days_before=7) if random.random() < 0.3 else None,
        "engagement_time": now,
        "impression_based": random.random() < 0.1,
        "is_organic": random.random() < 0.2,
        "idfa": random_id_string("idfa") if attrs["platform"] == "ios" else None,
        "idfv": random_id_string("idfv") if attrs["platform"] == "ios" else None,
    })


def send_ad_revenue(attrs, adid):
    revenue = round(random.uniform(0.0001, 0.1), 6)
    currency = random.choice(CURRENCIES)
    event_id = send_event("ad_revenue", attrs, adid, extra={
        "event": "ad_revenue",
        "event_name": "Ad Revenue",
        "revenue_float": revenue,
        "currency": currency,
        "reporting_revenue": revenue,
        "reporting_currency": currency,
        "ad_impressions_count": round(random.uniform(1, 50), 6),
        "ad_mediation_platform": random.choice(AD_MEDIATION_PLATFORMS),
        "ad_revenue_network": random.choice(AD_REVENUE_NETWORKS),
        "ad_revenue_placement": random.choice(AD_REVENUE_PLACEMENTS),
        "ad_revenue_unit": random.choice(AD_REVENUE_UNITS),
    })
    return {"event_id": event_id, "adid": adid, "reporting_revenue": revenue, "reporting_currency": currency}


# ---------- Luồng 2: subscription -> Postgres (Debezium CDC ra Kafka) ----------

def insert_subscription(cur, attrs, adid):
    now = datetime.now(timezone.utc)
    product_id = random.choice(list(SUBSCRIPTION_PRODUCTS))
    product = SUBSCRIPTION_PRODUCTS[product_id]
    row = {
        "original_transaction_id": random_id_string("otxn", 12),
        "adid": adid,
        "app_token": attrs["app_token"],
        "store_id": attrs["store_id"],
        "platform": attrs["platform"],
        "product_id": product_id,
        "sales_region": random.choice(SUBSCRIPTION_SALES_REGIONS),
        "price": product["price"],
        "currency": random.choice(CURRENCIES),
        "purchased_at": now,
        "expires_at": now + sim_days(product["period_days"]),
    }
    cur.execute(
        """
        INSERT INTO mobile_app.subscription
            (original_transaction_id, adid, app_token, store_id, platform, product_id, sales_region,
             price, currency, status, auto_renew, purchased_at, expires_at, updated_at)
        VALUES
            (%(original_transaction_id)s, %(adid)s, %(app_token)s, %(store_id)s, %(platform)s, %(product_id)s,
             %(sales_region)s, %(price)s, %(currency)s, 'active', true, %(purchased_at)s, %(expires_at)s, now())
        RETURNING id
        """,
        row,
    )
    return {"id": cur.fetchone()[0], **row}


def renew_due_subscriptions(cur):
    # Tới hạn: gói active hết kỳ, hoặc gói billing_retry hết thời gian thử trừ tiền lại.
    # SKIP LOCKED: chạy nhiều replica simulator thì mỗi replica xử lý gói khác nhau
    cur.execute(
        """
        SELECT id, status, auto_renew, product_id
        FROM mobile_app.subscription
        WHERE (status = 'active' AND expires_at <= now())
           OR (status = 'billing_retry' AND expires_at + %(retry)s <= now())
        LIMIT 100
        FOR UPDATE SKIP LOCKED
        """,
        {"retry": sim_days(BILLING_RETRY_DAYS)},
    )
    for sub_id, status, auto_renew, product_id in cur.fetchall():
        if status == "billing_retry" or not auto_renew:
            cur.execute(
                "UPDATE mobile_app.subscription SET status = 'expired', updated_at = now() WHERE id = %s",
                (sub_id,),
            )
        elif random.random() < BILLING_FAIL_RATE:
            # expires_at giữ nguyên: hạn chót thử lại = expires_at + BILLING_RETRY_DAYS
            cur.execute(
                "UPDATE mobile_app.subscription SET status = 'billing_retry', updated_at = now() WHERE id = %s",
                (sub_id,),
            )
        else:
            renew_subscription(cur, sub_id, product_id)


def renew_subscription(cur, sub_id, product_id):
    cur.execute(
        """
        UPDATE mobile_app.subscription
        SET status = 'active', expires_at = now() + %s, renewal_count = renewal_count + 1, updated_at = now()
        WHERE id = %s
        """,
        (sim_days(SUBSCRIPTION_PRODUCTS[product_id]["period_days"]), sub_id),
    )


def cancel_random_subscription(cur):
    # Huỷ = tắt auto-renew. Gói vẫn active, user vẫn dùng được tới expires_at
    cur.execute(
        """
        UPDATE mobile_app.subscription
        SET auto_renew = false, cancelled_at = now(), updated_at = now()
        WHERE id = (
            SELECT id FROM mobile_app.subscription
            WHERE status = 'active' AND auto_renew
            ORDER BY random() LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        """
    )


def recover_random_subscription(cur):
    cur.execute(
        """
        SELECT id, product_id FROM mobile_app.subscription
        WHERE status = 'billing_retry'
        ORDER BY random() LIMIT 1
        FOR UPDATE SKIP LOCKED
        """
    )
    row = cur.fetchone()
    if row:
        renew_subscription(cur, *row)


# ---------- Vòng lặp mô phỏng ----------

def simulate_user():
    """1 user cài app: log đi thẳng Kafka, mua gói thì ghi Postgres."""
    attrs = random_tracker_attrs()
    adid = random_id_string("adid")
    install_event_id = send_install(attrs, adid)
    ad_revenue_events = [send_ad_revenue(attrs, adid) for _ in range(random.randint(0, 50))]

    subscription = None
    if random.random() < SUBSCRIBE_RATE:
        with transaction() as cur:
            subscription = insert_subscription(cur, attrs, adid)

    return {
        "install": {"event_id": install_event_id, "adid": adid, **attrs},
        "ad_revenue_events": ad_revenue_events,
        "subscription": subscription,
    }


def advance_subscriptions():
    with transaction() as cur:
        renew_due_subscriptions(cur)
        if random.random() < CANCEL_RATE:
            cancel_random_subscription(cur)
        if random.random() < RECOVER_RATE:
            recover_random_subscription(cur)


@app.post("/events/install")
def create_random_install_event():
    return simulate_user()


@app.get("/health")
def health():
    return {"status": "ok"}


async def event_loop():
    while True:
        # 2 luồng chạy độc lập: Kafka lỗi thì subscription vẫn chạy, và ngược lại
        for step in (simulate_user, advance_subscriptions):
            try:
                step()
            except Exception as exc:
                print(f"{step.__name__} error: {exc}")
        await asyncio.sleep(random.uniform(0.1, 3))
