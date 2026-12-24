# k8s/lakehouse

Lakehouse lane trên k8s (minikube, chỉ để học). Namespace `lakehouse`. Cần chạy [k8s/streaming](../streaming/README.md) trước vì Spark đọc Kafka ở đó. Storage nằm trên AWS (S3 + Glue), dựng bằng Terraform ở [infra/](../../infra/README.md).

```
kafka (ns streaming) → spark-streaming → Iceberg trên S3, danh sách bảng trong Glue
                                         trino → metabase
```

## Thành phần

| Thư mục | Resource | Ghi chú |
|---|---|---|
| `spark/` | 4 Deployment, 2 Service, PVC | master, worker ×2, driver của job streaming, history server |
| `trino/` | Deployment, Service, ConfigMap | Catalog `iceberg` (Glue) từ `iceberg.properties` |
| `tooling-db/`, `metabase/` | StatefulSet / Deployment, Service | Metabase lưu dashboard trong `tooling-db` |

## Chạy

```bash
# 1. RAM: cả 3 lane cần khoảng 13GB. Chỉ có tác dụng khi tạo cluster mới
minikube config set memory 13g

# 2. Secret
cp -r k8s/lakehouse/secrets.example k8s/lakehouse/secrets   # rồi sửa password trong tooling.env
make tf-apply && make aws-secrets                           # aws.env lấy từ output Terraform, xem infra/

# 3. Image spark trên GHCR (private) + secret để pull
make spark-push TAG=0.1.0 && make ghcr-pull-secret

# 4. Apply
kubectl apply -k k8s/lakehouse
kubectl -n lakehouse get pods -w
```

1–2 phút đầu `spark-streaming` restart vài lần là bình thường: chưa có topic (`mobile-app.event` hoặc topic CDC) thì job lỗi và chạy lại.

## Mở UI

| UI | Lệnh | Địa chỉ |
|---|---|---|
| Spark master | `kubectl -n lakehouse port-forward svc/spark-master 7070:8080` | http://localhost:7070 |
| Spark History | `kubectl -n lakehouse port-forward svc/spark-history-server 18080:18080` | http://localhost:18080 |
| Trino | `kubectl -n lakehouse port-forward svc/trino 8050:8080` | http://localhost:8050 |
| Metabase | `kubectl -n lakehouse port-forward svc/metabase 3000:3000` | http://localhost:3000 |

## Kiểm tra

```bash
# Spark đang chạy
kubectl -n lakehouse logs deploy/spark-streaming --tail=20

# Bảng bronze đọc được từ Trino (sau trigger đầu tiên, khoảng 1 phút)
kubectl -n lakehouse exec deploy/trino -- trino --execute "SELECT count(*) FROM iceberg.bronze.app_event"
kubectl -n lakehouse exec deploy/trino -- trino --execute "SELECT __op, status, count(*) FROM iceberg.bronze.subscription_cdc GROUP BY 1, 2"

# Gold (silver chạy sau bronze 1 trigger, khoảng 2 phút)
kubectl -n lakehouse exec deploy/trino -- trino --execute "SELECT * FROM iceberg.gold.app_daily_kpi ORDER BY event_date DESC LIMIT 10"
kubectl -n lakehouse exec deploy/trino -- trino --execute "SELECT * FROM iceberg.gold.subscription_kpi"
```

## Tự thử để hiểu

Đoán kết quả trước khi chạy.

| Thử | Quan sát |
|---|---|
| `kubectl -n lakehouse delete pod -l app=trino` | Pod mới có tên và IP khác, Service `trino` vẫn gọi được |
| `kubectl -n lakehouse scale deploy/spark-worker --replicas=3` | Spark master nhận thêm worker |
| Sửa `trino/iceberg.properties` rồi apply lại | Hash của ConfigMap đổi, Trino tự tạo pod mới |
| Đổi label `app: trino` trong `trino/service.yaml` rồi apply | `kubectl -n lakehouse get endpointslices` cho thấy Service không còn trỏ vào pod nào |

## Lưu ý

- **Spark và Trino dùng chung Glue catalog**: bảng Spark tạo thì Trino thấy ngay.
- **Pod worker không có env `AWS_*`**: key của S3FileIO truyền qua property catalog trong [spark_builder.py](../../spark/spark_builder.py), Iceberg gửi kèm xuống executor.
- **Script init của Postgres chỉ chạy khi PVC còn trống.** Sửa `init.sql` sau đó thì phải tự chạy phần SQL mới bằng `psql`.
- **Xoá lane**: `kubectl delete -k k8s/lakehouse` xoá namespace `lakehouse` và PVC (Metabase, Spark event log). Dữ liệu bảng nằm trên S3, chỉ mất khi `make tf-destroy`.
