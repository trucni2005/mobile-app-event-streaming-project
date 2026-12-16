# Mobile App Streaming Event

Pipeline streaming mô phỏng event của mobile app (install, ad revenue, subscription). Chia 2 lane, mỗi lane 1 file compose ([backend](docker-compose.backend.yml), [data](docker-compose.data.yml)), nối nhau qua bảng Postgres `mobile_app.event` (Debezium đọc WAL). Mỗi lane có network riêng; chỉ `postgres` và `kconnect` join network chung `contract-net`.

## Kiến trúc

```mermaid
flowchart TB
    subgraph BE["BACKEND LANE"]
        SIM["simulator"]
        PG[("Postgres<br/>mobile_app.event")]
        SIM --> PG
    end

    subgraph DATA["DATA LANE"]
        DBZ["Debezium"]
        K[["Kafka<br/>mobile-app-dbserver.mobile_app.event"]]
        SR["Schema Registry"]
        SPB["Spark Streaming"]
        BR[("Iceberg bronze<br/>mobile_app_events")]
        SIL[("Iceberg silver")]
        GOLD[("Iceberg gold")]
        TR["Trino"]
        MB["Metabase"]
        DBZ --> K --> SPB --> BR -.-> SIL -.-> GOLD --> TR --> MB
        DBZ -.-> SR -.-> SPB
    end

    PG -- "CDC (WAL) qua contract-net" --> DBZ
```

| Lane | Service | Vai trò |
|---|---|---|
| Backend | simulator | FastAPI sinh event, ghi vào `mobile_app.event` |
| Backend | postgres | OLTP, `wal_level=logical` |
| Data | kconnect | Debezium: CDC từ Postgres → Kafka (Avro) |
| Data | kafka1/2/3, schema-registry, kafka-ui | Kafka KRaft 3 broker, lưu Avro schema, UI |
| Data | spark-master/worker-1/worker-2, spark-history-server | Chạy job streaming ([spark/](spark/)) |
| Data | minio, iceberg-rest | Object storage + Iceberg REST catalog |
| Data | trino, tooling-db, metabase | Query SQL + dashboard |

## Đổi schema (Postgres → bronze)

Backend `ALTER TABLE` kiểu gì thì bronze vẫn ghi được. Việc parse đúng định dạng để silver lo.

| Lớp | Xử lý | Ở đâu |
|---|---|---|
| Schema Registry | Compatibility `NONE` cho subject `mobile-app-dbserver.mobile_app.event-value`: Debezium đăng ký được mọi schema mới | `make schema-compat` |
| Spark | Decode từng message bằng đúng schema theo id, cast hết cột payload sang string. Thêm `_schema_id`, `_kafka_timestamp`. `event_date` lấy từ `_kafka_timestamp` (không phụ thuộc kiểu cột payload) | [sink_to_bronze.py](spark/bronze/sink_to_bronze.py) |
| Iceberg | Job tự tạo bảng với `write.spark.accept-any-schema`, ghi bằng `mergeSchema`, tắt `spark.sql.iceberg.check-ordering` (ghi theo tên cột) | [sink_to_bronze.py](spark/bronze/sink_to_bronze.py) |

Thứ tự chạy: `make schema-compat` trước `make register-connector`.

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
