# Adjust Streaming Project

Pipeline dữ liệu streaming mô phỏng sự kiện attribution kiểu Adjust (install, ad revenue, subscription). Hệ thống chia làm 2 lane, nối với nhau qua **Kafka topic + Schema Registry** (hợp đồng dữ liệu giữa 2 lane):

- **Backend lane** — sinh event, lưu OLTP (Postgres), bắt CDC (Debezium) và publish Avro lên Kafka.
- **Data lane** — Spark Structured Streaming đọc Kafka, ghi bảng Iceberg trên MinIO (bronze → silver → gold), query bằng Trino, dashboard bằng Metabase.

## Kiến trúc

```mermaid
flowchart TB
    subgraph BE["BACKEND LANE"]
        SIM["simulator"]
        PG[("Postgres<br/>adjust.event")]
        DBZ["Debezium"]
        K[["Kafka<br/>adjust-dbserver.adjust.event"]]
        SR["Schema Registry"]
        SIM --> PG --> DBZ --> K
        DBZ -.-> SR
    end

    subgraph DATA["DATA LANE"]
        SPB["Spark Streaming"]
        BR[("Iceberg bronze<br/>adjust_events")]
        SIL[("Iceberg silver")]
        GOLD[("Iceberg gold")]
        TR["Trino"]
        MB["Metabase"]
        SPB --> BR -.-> SIL -.-> GOLD --> TR --> MB
    end

    K --> SPB
    SR -.-> SPB
```

> Iceberg lưu trên MinIO (`s3a://lakehouse/<env>`). Nét đứt bronze → silver → gold = chưa có job. Spark hiện dùng Iceberg **hadoop catalog**, còn Trino đọc qua **REST catalog** (`iceberg-rest`), nên Trino chưa thấy bảng do Spark tạo.

### Backend lane

| Service | Vai trò |
|---|---|
| **simulator** | FastAPI sinh event install / ad-revenue / subscription ngẫu nhiên, ghi vào `adjust.event`. |
| **postgres** | OLTP, `wal_level=logical`; bảng `adjust.event` đặt `REPLICA IDENTITY FULL` để CDC có đủ cột. DDL: [ddl/postgresql/init.sql](ddl/postgresql/init.sql). |
| **kconnect** (Debezium) | Bắt CDC từ Postgres, publish lên Kafka. Connector phải đăng ký tay — xem [Setup](#setup) bước 4. |
| **schema-registry** | Lưu Avro schema của value; Debezium tự đăng ký version mới khi bảng đổi DDL. Spark lấy bản `latest` 1 lần mỗi micro-batch. |
| **kafka1/2/3** | Cluster KRaft 3 broker (không ZooKeeper). |
| **kafka-ui** | Xem topic, message, trạng thái connector. |

### Data lane

| Service | Vai trò |
|---|---|
| **spark-master / spark-worker-1 / spark-worker-2** | Chạy các job trong `CONFIG_JOBS` của [spark/spark_builder.py](spark/spark_builder.py). Hiện chỉ có bronze: [spark/bronze/sink_to_bronze.py](spark/bronze/sink_to_bronze.py). |
| **spark-history-server** | Xem lại event log của các job đã chạy. |
| **minio** + **minio-init** | Object storage S3; `minio-init` tạo sẵn `lakehouse/{dev,prod}` và `data/{dev,prod}` (idempotent). |
| **iceberg-rest** | Iceberg REST catalog, warehouse `s3://lakehouse/${ENV}`. Hiện chỉ Trino dùng. |
| **trino** | SQL engine đọc Iceberg qua REST catalog ([trino/catalog/iceberg.properties](trino/catalog/iceberg.properties)). |
| **tooling-db** + **metabase** | Postgres metadata cho Metabase (và DB `iceberg_catalog` dự phòng cho catalog JDBC); Metabase làm dashboard. |

## Schema: Kafka (hợp đồng giữa 2 lane)

| Thuộc tính | Giá trị |
|---|---|
| Topic | `adjust-dbserver.adjust.event` (`<database.server.name>.<schema>.<table>`) |
| Partition / replication | 4 partitions, RF 3, `min.insync.replicas=2` |
| Retention | `log.retention.ms=360000` (~6 phút) hoặc 1 GB/partition |
| Key | `StringConverter` — primary key dạng chuỗi, vd. `Struct{id=123}` |
| Value | Avro (`AvroConverter`), subject `adjust-dbserver.adjust.event-value` |
| Wire format | `[0x00 magic][4 byte schema id][Avro payload]` → Spark bỏ 5 byte đầu: `substring(value, 6, length(value) - 5)` |
| Envelope | Đã unwrap bởi `ExtractNewRecordState`: value là **1 row phẳng** của `adjust.event` (không có `before/after/op`). Delete bị bỏ qua (mặc định `delete.handling.mode=drop`). |

Mapping kiểu (mặc định Debezium: `time.precision.mode=adaptive`, `decimal.handling.mode=precise`):

| Postgres | Kafka Avro | Iceberg bronze |
|---|---|---|
| `SERIAL` (`id`) | `int` | `int` |
| `VARCHAR(n)` | `["null","string"]` | `string` |
| `TIMESTAMP` | `long` — epoch **micro**giây (`io.debezium.time.MicroTimestamp`) | `long` |
| `NUMERIC(18,6)` | `bytes` logical `decimal(18,6)` | `decimal(18,6)` |
| `BOOLEAN` | `boolean` | `boolean` |
| — | — | `event_date date` (sinh thêm, partition) |

Nhóm field của value (55 cột, giống hệt `adjust.event`):

| Nhóm | Field |
|---|---|
| Định danh & thời gian | `id`, `activity_kind`, `created_at` |
| App | `app_token`, `store_id`, `app_name`, `app_version`, `platform`, `environment`, `sdk_version` |
| Thiết bị & địa lý | `os_name`, `os_version`, `device_type`, `device_model`, `language`, `country`, `country_subdivision`, `city`, `timezone` |
| Device ID | `adid`, `gps_adid`, `idfa`, `idfv` |
| Attribution | `tracker`, `tracker_name`, `network_name`, `campaign_name`, `adgroup_name`, `creative_name`, `is_organic`, `impression_based` |
| Event & revenue | `event`, `event_name`, `revenue_float`, `currency`, `reporting_revenue`, `reporting_currency`, `reporting_cost` |
| Ad revenue | `ad_impressions_count`, `ad_mediation_platform`, `ad_revenue_network`, `ad_revenue_placement`, `ad_revenue_unit` |
| Subscription | `subscription_event_type`, `subscription_purchased_at`, `subscription_expiration_time`, `subscription_cancelled_at`, `subscription_transaction_id`, `subscription_original_transaction_id`, `subscription_product_id`, `subscription_sales_region` |
| Mốc thời gian funnel | `installed_at`, `click_time`, `impression_time`, `engagement_time` |

> [schema/adjust-event.avsc](schema/adjust-event.avsc) là schema tham khảo (`make register-schema` đăng ký vào subject `adjust.event-value`). Spark **không** đọc subject này mà đọc schema do Debezium tự đăng ký ở `adjust-dbserver.adjust.event-value`, nên kiểu thực tế theo bảng mapping ở trên (vd. timestamp là micro giây, không phải `timestamp-millis` như trong file avsc).

## Schema: Iceberg

### Catalog & đường dẫn

| Thuộc tính | Giá trị | Nguồn |
|---|---|---|
| Catalog Spark | `catalog` (env `ICEBERG_CATALOG`), type `hadoop` | [spark/spark_builder.py](spark/spark_builder.py) |
| Warehouse | `s3a://lakehouse/<env>` (env `ICEBERG_WAREHOUSE`, `<env>` = `ENV`, mặc định `dev`) | |
| Tên bảng | `<catalog>.<layer>.<table>` → `catalog.bronze.adjust_events` | `table` trong [spark/bronze/config.yaml](spark/bronze/config.yaml) |
| Vị trí file | `s3a://lakehouse/<env>/bronze/adjust_events/{metadata,data}/` | |
| Checkpoint | `s3a://data/checkpoints/<env>/<layer>/<job>` → `.../bronze/sink_adjust_event_to_bronze` | env `CHECKPOINT_LOCATION` |

### Bảng theo layer

```mermaid
erDiagram
    BRONZE_ADJUST_EVENTS {
        int id
        string activity_kind
        long created_at "epoch micros"
        string app_token
        string platform
        string country
        string tracker
        string network_name
        string campaign_name
        decimal revenue_float "18,6"
        decimal reporting_revenue "18,6"
        string subscription_event_type
        boolean is_organic
        string _other_cols "... 55 cột như Kafka value"
        date event_date "PARTITION"
    }
    SILVER_ADJUST_EVENTS {
        int id "dedupe key"
        timestamp created_at "đã chuẩn hóa"
        string _conformed_cols "cast type, clean"
        date event_date "PARTITION"
    }
    DIM_APP {
        string app_token PK
        string app_name
        string platform
    }
    DIM_CAMPAIGN {
        string tracker PK
        string network_name
        string campaign_name
    }
    FACT_DAILY {
        date event_date
        string app_token FK
        string tracker FK
        long installs
        decimal revenue
    }
    BRONZE_ADJUST_EVENTS ||--o{ SILVER_ADJUST_EVENTS : "readStream iceberg"
    SILVER_ADJUST_EVENTS ||--o{ FACT_DAILY : "window agg + MERGE INTO"
    DIM_APP ||--o{ FACT_DAILY : app_token
    DIM_CAMPAIGN ||--o{ FACT_DAILY : tracker
```

| Layer | Bảng | Ghi | Partition | Trạng thái |
|---|---|---|---|---|
| Bronze | `catalog.bronze.adjust_events` | `foreachBatch` + `saveAsTable` append, trigger 1 phút | `event_date` (= `from_unixtime(created_at / 1e6)`) | **Đang chạy** |
| Silver | `catalog.silver.<table>` | đọc Bronze bằng `readStream.format("iceberg")`, dedupe theo `id`, cast type, chuẩn hóa timestamp, append | `event_date` | Thiết kế |
| Gold — dim | `catalog.gold.dim_app`, `catalog.gold.dim_campaign` | upsert `foreachBatch` + `MERGE INTO` | — | Thiết kế |
| Gold — fact | `catalog.gold.fact_installs_daily`, `fact_revenue_daily`, `fact_ad_revenue_daily`, `fact_subscription_daily`, `fact_events_daily` | `groupBy(window(...), keys).agg(...)` + watermark, ghi `foreachBatch` + `MERGE INTO` (mỗi micro-batch có thể cập nhật lại số của cùng 1 ngày, nên không dùng append) | `event_date` | Thiết kế |

Thêm job mới: thêm block vào `spark/<layer>/config.yaml` (có `source` = tên module, `table`), viết `run(spark, config)` trong `spark/<layer>/<source>.py`, rồi thêm `'<layer>.<job_key>'` vào `CONFIG_JOBS`.

## Setup

1. Copy `.env.example` thành `.env` và điền giá trị (gồm `ENV`, thông tin Postgres cho simulator, credentials MinIO: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `S3_ENDPOINT`).
2. Backend lane: `make postgres-up`, `make kafka-up` (Kafka + kconnect + schema-registry + kafka-ui), `make simulator-up`. DDL Postgres chạy tự động lần đầu qua `docker-entrypoint-initdb.d`.
3. Data lane: `make minio-up` (minio, minio-init, tooling-db, iceberg-rest), sau đó `make trino-up`, `make metabase-up` nếu cần query/dashboard.
4. `make register-connector` để đăng ký connector Debezium (không persist — phải chạy lại sau khi teardown/wipe volume). Kiểm tra: `make connector-status` hoặc Kafka UI (http://localhost:8086 → Kafka Connect → debezium).
5. `make spark-up` (khởi động Spark và submit) hoặc `make spark-submit` nếu Spark đã chạy — submit [spark/spark_builder.py](spark/spark_builder.py), chạy toàn bộ job trong `CONFIG_JOBS`. Credentials MinIO lấy từ `.env`, truyền vào container qua `-e`.

## Ports

| Lane | Service | Port | Ghi chú |
|---|---|---|---|
| Backend | Simulator (FastAPI) | 8000 | |
| Backend | Postgres | 5434 | map vào 5432 trong container |
| Backend | Kafka (broker 1/2/3) | 9092 / 9094 / 9096 | controller: 9093 / 9095 / 9097 |
| Backend | Kafka Connect (Debezium) | 8083 | |
| Backend | Schema Registry | 8081 | |
| Backend | Kafka UI | 8086 | map vào 8080 trong container |
| Data | Spark master UI | 7070 | map vào 8080 trong container |
| Data | Spark master RPC | 7077 | |
| Data | Spark driver UI | 4040 | chỉ lên khi có job đang chạy |
| Data | Spark worker 1 / 2 UI | 8091 / 8092 | |
| Data | Spark History Server | 18080 | |
| Data | MinIO API / Console | 9000 / 9001 | user/pass = `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` |
| Data | Iceberg REST catalog | 8181 | |
| Data | Trino | 8050 | |
| Data | Tooling DB (Postgres) | 5435 | metadata Metabase |
| Data | Metabase | 3000 | |
