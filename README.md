# Mobile App Event Streaming Data Platform

Pipeline streaming mô phỏng event của mobile app (install, ad revenue, subscription): Kafka + Debezium CDC → Spark Structured Streaming → Iceberg lakehouse (bronze / silver / gold) trên S3 + Glue → Trino, Metabase. Chạy trên k8s (minikube), mỗi lane 1 namespace: [backend](k8s/backend/README.md), [streaming](k8s/streaming/README.md), [lakehouse](k8s/lakehouse/README.md).

## Tech stack

| Nhóm | Công nghệ |
|---|---|
| Nguồn dữ liệu | Python (FastAPI simulator), PostgreSQL |
| Streaming | Apache Kafka (KRaft, 3 broker), Debezium, Schema Registry (Avro) |
| Xử lý | Spark Structured Streaming |
| Lakehouse | Apache Iceberg, Amazon S3, AWS Glue Data Catalog ([infra/](infra/README.md)) |
| Query & BI | Trino, Metabase |
| Hạ tầng | Kubernetes (minikube), GitHub Actions, GHCR |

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

Dữ liệu đi 2 đường, chọn theo bản chất:

| Dữ liệu | Bản chất | Đường đi |
|---|---|---|
| install, ad revenue | Log: ghi 1 lần, backend không đọc lại | simulator gửi thẳng Kafka (Avro) |
| subscription | Trạng thái backend cần đọc lại (renew, huỷ, hết hạn) | simulator ghi Postgres, Debezium đọc WAL ra Kafka |

## Bronze → silver → gold

3 layer chạy chung 1 driver Spark ([spark_builder.py](spark/spark_builder.py)), mỗi job 1 streaming query, trigger 1 phút.

| Bảng | Nội dung | Cách ghi |
|---|---|---|
| `bronze.app_event` | Log event thô, mọi cột là string | Append |
| `bronze.subscription_cdc` | Changelog của `mobile_app.subscription` (`__op`, `__lsn`) | Append |
| `silver.app_event` | Đã ép kiểu, partition theo ngày event | `MERGE` chỉ insert `event_id` chưa có: không sinh dòng trùng |
| `silver.subscription` | Trạng thái hiện tại, 1 dòng / gói | `MERGE` theo `id`, chỉ ghi đè khi `_lsn` mới hơn |
| `gold.app_daily_kpi` | Install, impression, doanh thu quảng cáo theo ngày, app, quốc gia, network | Ghi đè partition các ngày vừa có event mới (tính cả event đến muộn) |
| `gold.subscription_kpi` | Số gói theo product, trạng thái, MRR | Tính lại toàn bộ (bảng nhỏ) |

## Setup

```bash
minikube config set memory 13g && minikube start
cp -r k8s/<lane>/secrets.example k8s/<lane>/secrets   # cho cả 3 lane, rồi sửa password

kubectl apply -k k8s/backend   && kubectl -n backend get pods -w
kubectl apply -k k8s/streaming && kubectl -n streaming get pods -w
terraform -chdir=infra init && terraform -chdir=infra apply && make aws-secrets
kubectl apply -k k8s/lakehouse && kubectl -n lakehouse get pods -w
```

Tắt: `kubectl -n <lane> scale deploy,sts --all --replicas=0` (giữ PVC) hoặc `minikube stop`.

## CI/CD

[images.yml](.github/workflows/images.yml): push lên `main` → build image có thay đổi, push GHCR tag `sha-<commit>` → bot cập nhật tag trong `k8s/`. Local: `git pull` rồi `kubectl apply -k` lại. Riêng streaming phải xoá Job trước (template Job không sửa được): `kubectl -n streaming delete job register-connector`.
