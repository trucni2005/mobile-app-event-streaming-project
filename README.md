# Mobile App Streaming Event

Pipeline streaming mô phỏng event của mobile app (install, ad revenue, subscription). Chia 2 lane, mỗi lane 1 file compose ([backend](docker-compose.backend.yml), [data](docker-compose.data.yml)), nối nhau qua bảng Postgres `adjust.event` (Debezium đọc WAL). Mỗi lane có network riêng; chỉ `postgres` và `kconnect` join network chung `contract-net`.

## Kiến trúc

```mermaid
flowchart TB
    subgraph BE["BACKEND LANE"]
        SIM["simulator"]
        PG[("Postgres<br/>adjust.event")]
        SIM --> PG
    end

    subgraph DATA["DATA LANE"]
        DBZ["Debezium"]
        K[["Kafka<br/>adjust-dbserver.adjust.event"]]
        SR["Schema Registry"]
        SPB["Spark Streaming"]
        BR[("Iceberg bronze<br/>adjust_events")]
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
| Backend | simulator | FastAPI sinh event, ghi vào `adjust.event` |
| Backend | postgres | OLTP, `wal_level=logical` |
| Data | kconnect | Debezium: CDC từ Postgres → Kafka (Avro) |
| Data | kafka1/2/3, schema-registry, kafka-ui | Kafka KRaft 3 broker, lưu Avro schema, UI |
| Data | spark-master/worker-1/worker-2, spark-history-server | Chạy job streaming ([spark/](spark/)) |
| Data | minio, iceberg-rest | Object storage + Iceberg REST catalog |
| Data | trino, tooling-db, metabase | Query SQL + dashboard |
