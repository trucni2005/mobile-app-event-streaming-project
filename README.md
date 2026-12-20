# Mobile App Streaming Event

Pipeline streaming mô phỏng event của mobile app (install, ad revenue, subscription). Chạy trên k8s (minikube), chia 3 lane, mỗi lane 1 namespace ([backend](k8s/backend/README.md), [streaming](k8s/streaming/README.md), [lakehouse](k8s/lakehouse/README.md)). Backend và streaming nối nhau qua bảng Postgres `mobile_app.event` (Debezium đọc WAL), streaming và lakehouse nối nhau qua topic Kafka.

## Kiến trúc

```mermaid
flowchart TB
    subgraph BE["BACKEND LANE"]
        SIM["simulator"]
        PG[("Postgres<br/>mobile_app.event")]
        SIM --> PG
    end

    subgraph ST["STREAMING LANE"]
        DBZ["Debezium"]
        K[["Kafka<br/>mobile-app-dbserver.mobile_app.event"]]
        SR["Schema Registry"]
        DBZ --> K
        DBZ -.-> SR
    end

    subgraph LH["LAKEHOUSE LANE"]
        SPB["Spark Streaming"]
        BR[("Iceberg bronze<br/>mobile_app_events")]
        SIL[("Iceberg silver")]
        GOLD[("Iceberg gold")]
        TR["Trino"]
        MB["Metabase"]
        SPB --> BR -.-> SIL -.-> GOLD --> TR --> MB
    end

    K --> SPB
    SR -.-> SPB

    PG -- "CDC (WAL)" --> DBZ
```

| Lane | Service | Vai trò |
|---|---|---|
| Backend | simulator | FastAPI sinh event, ghi vào `mobile_app.event` |
| Backend | postgres | OLTP, `wal_level=logical` |
| Streaming | kconnect | Debezium: CDC từ Postgres → Kafka (Avro) |
| Streaming | kafka-0/1/2, schema-registry, kafka-ui | Kafka KRaft 3 broker, lưu Avro schema, UI |
| Lakehouse | spark-master, spark-worker (x2), spark-streaming, spark-history-server | Chạy job streaming ([spark/](spark/)) |
| Lakehouse | minio, iceberg-rest | Object storage + Iceberg REST catalog |
| Lakehouse | trino, tooling-db, metabase | Query SQL + dashboard |

## Đổi schema (Postgres → bronze)

Backend `ALTER TABLE` kiểu gì thì bronze vẫn ghi được. Việc parse đúng định dạng để silver lo.

| Lớp | Xử lý | Ở đâu |
|---|---|---|
| Schema Registry | Compatibility `NONE` cho subject `mobile-app-dbserver.mobile_app.event-value`: Debezium đăng ký được mọi schema mới | [register-job.yaml](k8s/streaming/kconnect/register-job.yaml) |
| Spark | Decode từng message bằng đúng schema theo id, cast hết cột payload sang string. Thêm `_schema_id`, `_kafka_timestamp`. `event_date` lấy từ `_kafka_timestamp` (không phụ thuộc kiểu cột payload) | [sink_to_bronze.py](spark/bronze/sink_to_bronze.py) |
| Iceberg | Job tự tạo bảng với `write.spark.accept-any-schema`, ghi bằng `mergeSchema`, tắt `spark.sql.iceberg.check-ordering` (ghi theo tên cột) | [sink_to_bronze.py](spark/bronze/sink_to_bronze.py) |

Job `register-connector` đặt compatibility trước rồi mới đăng ký connector.

| Thay đổi ở Postgres | Bronze |
|---|---|
| Thêm cột | Thêm cột string, dòng cũ null |
| Xoá cột | Cột vẫn còn, dòng mới null |
| Đổi tên cột | Như xoá cột cũ + thêm cột mới |
| Đổi kiểu cột | Bảng không đổi (đã là string), nhưng giá trị đổi định dạng. Vd `created_at` `TIMESTAMP` → `TIMESTAMPTZ`: `"1765876543000000"` → `"2026-12-16T09:15:43Z"` |

Silver parse theo `_schema_id` (xem schema: `curl localhost:8081/schemas/ids/<id>`).

Lưu ý:
- Bảng bronze tạo từ code cũ (cột giữ kiểu gốc) phải `DROP TABLE catalog.bronze.mobile_app_events` để job tạo lại bảng all-string. Muốn nạp lại từ đầu thì xoá thêm checkpoint (chỉ còn dữ liệu trong retention Kafka).
- Message hỏng vẫn làm chết job: `from_avro` chạy `FAILFAST`.
