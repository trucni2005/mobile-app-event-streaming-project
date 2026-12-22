# k8s/lakehouse

Lakehouse lane trên k8s (minikube, chỉ để học). Namespace `lakehouse`. Cần chạy [k8s/streaming](../streaming/README.md) trước vì Spark đọc Kafka ở đó.

```
kafka (ns streaming) → spark-streaming → Iceberg (file trên minio, catalog ở iceberg-rest)
                                         trino → metabase
```

## Thành phần

| Thư mục | Resource | Ghi chú |
|---|---|---|
| `minio/` | StatefulSet, Service, Job | Job `minio-init` tạo bucket |
| `iceberg-rest/` | Deployment, Service | REST catalog chung cho Spark (ghi) và Trino (đọc), lưu trong DB `iceberg_catalog` của `tooling-db` |
| `spark/` | 4 Deployment, 2 Service, PVC | master, worker ×2, driver của job streaming, history server |
| `trino/` | Deployment, Service, ConfigMap | Catalog `iceberg` từ `iceberg.properties` |
| `tooling-db/`, `metabase/` | StatefulSet / Deployment, Service | `tooling-db` chứa DB của Metabase và của Iceberg catalog |

## Chạy

```bash
# 1. RAM: cả 3 lane cần khoảng 13GB. Chỉ có tác dụng khi tạo cluster mới
minikube config set memory 13g

# 2. Secret
cp -r k8s/lakehouse/secrets.example k8s/lakehouse/secrets   # rồi sửa password, MinIO cần tối thiểu 8 ký tự

# 3. Image tự build
docker build -t spark:dev --target spark . && minikube image load spark:dev

# 4. Apply
kubectl apply -k k8s/lakehouse
kubectl -n lakehouse get pods -w
```

1–2 phút đầu `spark-streaming` restart vài lần là bình thường: chưa có topic CDC thì job lỗi và chạy lại.

## Mở UI

| UI | Lệnh | Địa chỉ |
|---|---|---|
| MinIO | `kubectl -n lakehouse port-forward svc/minio 9001:9001` | http://localhost:9001 |
| Spark master | `kubectl -n lakehouse port-forward svc/spark-master 7070:8080` | http://localhost:7070 |
| Spark History | `kubectl -n lakehouse port-forward svc/spark-history-server 18080:18080` | http://localhost:18080 |
| Trino | `kubectl -n lakehouse port-forward svc/trino 8050:8080` | http://localhost:8050 |
| Metabase | `kubectl -n lakehouse port-forward svc/metabase 3000:3000` | http://localhost:3000 |

## Kiểm tra

```bash
# Spark đang chạy
kubectl -n lakehouse logs deploy/spark-streaming --tail=20

# Bảng bronze đọc được từ Trino (sau trigger đầu tiên, khoảng 1 phút)
kubectl -n lakehouse exec deploy/trino -- trino --execute "SELECT count(*) FROM iceberg.bronze.mobile_app_events"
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

- **Job không sửa được sau khi tạo.** Đổi file Job hoặc secret của nó thì xoá trước: `kubectl -n lakehouse delete job minio-init`.
- **Script init của Postgres chỉ chạy khi PVC còn trống.** Sửa `init.sql` sau đó thì phải tự chạy phần SQL mới bằng `psql`.
- **Xoá lane**: `kubectl delete -k k8s/lakehouse` xoá luôn namespace `lakehouse` và toàn bộ PVC, tức là mất dữ liệu.
