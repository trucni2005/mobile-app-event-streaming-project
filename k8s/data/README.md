# k8s/streaming

Data lane trên k8s (minikube, chỉ để học), tương đương [docker-compose.data.yml](../../docker-compose.data.yml). Namespace `data`. Cần chạy [k8s/backend](../backend/README.md) trước vì Debezium đọc Postgres ở đó.

```
Postgres (ns backend) → kconnect → kafka → spark-streaming → Iceberg trên minio
                                                             trino → metabase
```

## Thành phần

| Thư mục | Resource | Ghi chú |
|---|---|---|
| `kafka/` | StatefulSet (3 pod), Service headless | KRaft, mỗi broker 1 PVC |
| `kconnect/` | Deployment, Service, Job | Job `register-connector` đăng ký Debezium |
| `schema-registry/`, `kafka-ui/` | Deployment, Service | |
| `minio/` | StatefulSet, Service, Job | Job `minio-init` tạo bucket |
| `iceberg-rest/` | Deployment, Service | Danh sách bảng nằm trong RAM, pod restart là mất |
| `spark/` | 4 Deployment, 2 Service, PVC | master, worker ×2, driver của job streaming, history server |
| `trino/` | Deployment, Service, ConfigMap | Catalog `iceberg` từ `iceberg.properties` |
| `tooling-db/`, `metabase/` | StatefulSet / Deployment, Service | Metabase lưu dashboard trong `tooling-db` |

## Chạy

```bash
# 1. RAM: cả 2 lane cần khoảng 13GB. Chỉ có tác dụng khi tạo cluster mới
minikube config set memory 13g

# 2. Secret (debezium.env phải khớp k8s/backend/secrets/debezium.env)
cp -r k8s/streaming/secrets.example k8s/streaming/secrets   # rồi sửa password, MinIO cần tối thiểu 8 ký tự

# 3. Image tự build
docker build -t kconnect:dev --target kconnect . && minikube image load kconnect:dev
docker build -t spark:dev --target spark . && minikube image load spark:dev

# 4. Apply
kubectl apply -k k8s/streaming
kubectl -n data get pods -w
```

1–2 phút đầu `schema-registry`, `kconnect`, `register-connector`, `spark-streaming` restart vài lần là bình thường: k8s không có `depends_on`, pod lỗi thì chạy lại tới khi Kafka sẵn sàng.

## Mở UI

| UI | Lệnh | Địa chỉ |
|---|---|---|
| Kafka UI | `kubectl -n data port-forward svc/kafka-ui 8086:8080` | http://localhost:8086 |
| MinIO | `kubectl -n data port-forward svc/minio 9001:9001` | http://localhost:9001 |
| Spark master | `kubectl -n data port-forward svc/spark-master 7070:8080` | http://localhost:7070 |
| Spark History | `kubectl -n data port-forward svc/spark-history-server 18080:18080` | http://localhost:18080 |
| Trino | `kubectl -n data port-forward svc/trino 8050:8080` | http://localhost:8050 |
| Metabase | `kubectl -n data port-forward svc/metabase 3000:3000` | http://localhost:3000 |

## Kiểm tra

```bash
# Connector: cả connector và task phải RUNNING
kubectl -n data exec deploy/kconnect -- curl -s localhost:8083/connectors/streaming-connector/status

# Event đã vào Kafka
kubectl -n data exec kafka-0 -- kafka-get-offsets --bootstrap-server localhost:9092 --topic mobile-app-dbserver.mobile_app.event

# Spark đang chạy
kubectl -n data logs deploy/spark-streaming --tail=20

# Trino
kubectl -n data exec deploy/trino -- trino --execute "SHOW CATALOGS"
```

## Tự thử để hiểu

Đoán kết quả trước khi chạy.

| Thử | Quan sát |
|---|---|
| `kubectl -n data delete pod -l app=trino` | Pod mới có tên và IP khác, Service `trino` vẫn gọi được |
| `kubectl -n data delete pod kafka-1` | Pod mới vẫn tên `kafka-1`, gắn lại đúng PVC cũ |
| `kubectl -n data scale deploy/spark-worker --replicas=3` | Spark master nhận thêm worker |
| Sửa `trino/iceberg.properties` rồi apply lại | Hash của ConfigMap đổi, Trino tự tạo pod mới |
| Đổi label `app: trino` trong `trino/service.yaml` rồi apply | `kubectl -n data get endpointslices` cho thấy Service không còn trỏ vào pod nào |
| `kubectl -n data describe pod <tên>` khi pod lỗi | Đọc mục `Events` ở cuối, đây là chỗ debug đầu tiên |

## Lưu ý

- **Trino chưa thấy bảng do Spark tạo**: Spark dùng catalog `hadoop`, Trino dùng REST catalog.
- **Job không sửa được sau khi tạo.** Đổi file Job hoặc secret của nó thì xoá trước: `kubectl -n data delete job register-connector minio-init`.
- **Connector `RUNNING` nhưng task `FAILED`**: xem mục `trace` trong status. Sửa xong nguyên nhân thì restart task: `kubectl -n data exec deploy/kconnect -- curl -s -X POST "localhost:8083/connectors/streaming-connector/restart?includeTasks=true&onlyFailed=true"`.
- **Script init của Postgres chỉ chạy khi PVC còn trống.** Sửa `init.sql`/`roles.sql` sau đó thì phải tự chạy phần SQL mới bằng `psql`.
- **Dừng lâu thì tắt cả minikube** (`minikube stop`). Nếu chỉ tắt `kconnect` mà Postgres vẫn chạy, replication slot giữ WAL tới 2GB rồi bị vô hiệu hoá.
- **Xoá lane**: `kubectl delete -k k8s/streaming` xoá luôn namespace `data` và toàn bộ PVC, tức là mất dữ liệu.
