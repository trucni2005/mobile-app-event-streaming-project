# Mobile App Streaming Event

Pipeline streaming mô phỏng event của mobile app (install, ad revenue, subscription). Chạy trên k8s (minikube), chia 3 lane, mỗi lane 1 namespace ([backend](k8s/backend/README.md), [streaming](k8s/streaming/README.md), [lakehouse](k8s/lakehouse/README.md)). Streaming và lakehouse nối nhau qua topic Kafka.

Dữ liệu đi 2 đường, chọn theo bản chất:

| Dữ liệu | Bản chất | Đường đi |
|---|---|---|
| install, ad revenue | Log: ghi 1 lần, backend không đọc lại | simulator gửi thẳng Kafka (Avro), topic `mobile-app.event` |
| subscription | Trạng thái backend cần (còn premium không?): renew, huỷ, trừ tiền lỗi, hết hạn | simulator ghi bảng Postgres `mobile_app.subscription`, Debezium đọc WAL ra topic `mobile-app-dbserver.mobile_app.subscription` |

## Kiến trúc

```mermaid
flowchart TB
    subgraph BE["BACKEND"]
        SIM["simulator"]
        PG[("Postgres<br/>mobile_app.subscription")]
    end

    subgraph ST["STREAMING"]
        KE[["Kafka<br/>mobile-app.event"]]
        DBZ["Debezium"]
        KS[["Kafka<br/>...mobile_app.subscription"]]
        SR["Schema Registry<br/>(Avro schema)"]
    end

    subgraph LH["LAKEHOUSE"]
        SPB["Spark<br/>Streaming"]
        BR[("bronze")]
        SV[("silver")]
        GD[("gold")]
        BI["Trino<br/>Metabase"]
    end

    SIM -- "install, ad revenue" --> KE
    SIM -- "subscription" --> PG
    PG -- "CDC" --> DBZ --> KS
    KE --> SPB
    KS --> SPB
    SPB --> BR --> SV --> GD --> BI
```

| Lane | Service | Vai trò |
|---|---|---|
| Backend | simulator | FastAPI sinh event: log gửi thẳng Kafka, subscription ghi/cập nhật `mobile_app.subscription` |
| Backend | postgres | OLTP, `wal_level=logical` |
| Streaming | kconnect | Debezium: CDC từ Postgres → Kafka (Avro) |
| Streaming | kafka-0/1/2, schema-registry, kafka-ui | Kafka KRaft 3 broker, lưu Avro schema, UI |
| Lakehouse | spark-master, spark-worker (x2), spark-streaming, spark-history-server | Chạy job streaming ([spark/](spark/)) |
| Lakehouse (AWS) | S3, Glue Data Catalog | Lưu bảng Iceberg + checkpoint, danh sách bảng. Dựng bằng Terraform ([infra/](infra/README.md)) |
| Lakehouse | trino, tooling-db, metabase | Query SQL + dashboard |

## Bronze → silver → gold

Cả 3 layer chạy chung 1 driver Spark ([spark_builder.py](spark/spark_builder.py)), mỗi job là 1 streaming query, trigger 1 phút. Silver đọc tiếp các snapshot mới của bảng bronze, gold tính lại ngay sau mỗi lần ghi silver.

| Bảng | Nội dung | Cách ghi |
|---|---|---|
| `bronze.app_event` | Log event thô, mọi cột là string | Append |
| `bronze.subscription_cdc` | Changelog của `mobile_app.subscription`, mỗi lần đổi trạng thái là 1 dòng (`__op`, `__lsn`) | Append |
| `silver.app_event` | Đã ép kiểu, partition theo ngày event xảy ra (`created_at`) | `MERGE` chỉ insert `event_id` chưa có: batch chạy lại hay message trùng không sinh dòng trùng |
| `silver.subscription` | Trạng thái hiện tại, 1 dòng / gói | `MERGE` theo `id`, chỉ ghi đè khi `_lsn` mới hơn: thay đổi cũ gửi lại thì bỏ qua |
| `gold.app_daily_kpi` | Install, impression, doanh thu quảng cáo theo ngày, app, quốc gia, network | Ghi đè partition các ngày vừa có event mới (event đến muộn vẫn được tính) |
| `gold.subscription_kpi` | Số gói theo product, trạng thái, và MRR (chỉ gói `active`) | Tính lại toàn bộ (bảng nhỏ) |

## Đổi schema (Postgres → bronze)

Áp dụng cho luồng CDC (`subscription_cdc`). Backend `ALTER TABLE` kiểu gì thì bronze vẫn ghi được. Bronze giữ dữ liệu thô, không parse lại kiểu.

Luồng log (`app_event`) thì khác: schema Avro do simulator (vai trò app) định nghĩa là contract, subject `mobile-app.event-value` giữ compatibility mặc định `BACKWARD`, schema mới phá vỡ consumer bị Schema Registry từ chối ngay lúc gửi.

| Lớp | Xử lý | Ở đâu |
|---|---|---|
| Schema Registry | Compatibility `NONE` cho subject `mobile-app-dbserver.mobile_app.subscription-value`: Debezium đăng ký được mọi schema mới | [register-job.yaml](k8s/streaming/kconnect/register-job.yaml) |
| Spark | Decode từng message bằng đúng schema theo id, cast hết cột payload sang string. Thêm `_schema_id`, `_kafka_timestamp`. `event_date` lấy từ `_kafka_timestamp` (không phụ thuộc kiểu cột payload) | [sink_to_bronze.py](spark/bronze/sink_to_bronze.py) |
| Iceberg | Job tự tạo bảng với `write.spark.accept-any-schema`, ghi bằng `mergeSchema`, tắt `spark.sql.iceberg.check-ordering` (ghi theo tên cột) | [sink_to_bronze.py](spark/bronze/sink_to_bronze.py) |

Job `register-connector` đặt compatibility trước rồi mới đăng ký connector.

| Thay đổi ở Postgres | Bronze |
|---|---|
| Thêm cột | Thêm cột string, dòng cũ null |
| Xoá cột | Cột vẫn còn, dòng mới null |
| Đổi tên cột | Như xoá cột cũ + thêm cột mới |
| Đổi kiểu cột | Bảng không đổi (đã là string), nhưng giá trị đổi định dạng. Vd `expires_at` `TIMESTAMPTZ` → `TIMESTAMP`: `"2026-12-16T09:15:43Z"` → `"1765876543000000"` |

## CI/CD image

[images.yml](.github/workflows/images.yml) chạy khi push lên `main` có đổi `Dockerfile`, `requirements.txt`, `jars.txt`, `simulator/`, `spark/`:

1. Chỉ build image có file thay đổi (`simulator`, `kconnect`, `spark`), push lên GHCR với tag `sha-<commit>`
2. Bot đổi tag trong manifest `k8s/` rồi commit lên `main`
3. Máy local: `git pull && make <lane>-up`, tag mới nên k8s rollout và pull image mới

Muốn build lại cả 3: Actions → images → Run workflow. Image public nên k8s pull không cần secret.
