# k8s/streaming

Streaming lane trên k8s (minikube). Namespace `streaming`. Cần chạy [k8s/backend](../backend/README.md) trước vì Debezium đọc Postgres ở đó, còn simulator gửi log thẳng vào Kafka ở đây. Dữ liệu được [k8s/lakehouse](../lakehouse/README.md) đọc tiếp.

```
simulator (ns backend) ───────────────────→ kafka (mobile-app.event) ──────────────────────────→ spark-streaming (ns lakehouse)
Postgres  (ns backend) → kconnect (Debezium) → kafka (mobile-app-dbserver.mobile_app.subscription) ↗
```

## Thành phần

| Thư mục | Resource | Ghi chú |
|---|---|---|
| `kafka/` | StatefulSet (3 pod), Service headless | KRaft, mỗi broker 1 PVC |
| `kconnect/` | Deployment, Service, Job | Job `register-connector` đăng ký Debezium |
| `schema-registry/`, `kafka-ui/` | Deployment, Service | |

Lane khác gọi vào bằng `<service>.streaming`, vd `kafka-0.kafka.streaming:9092`, `schema-registry.streaming:8081`.

## Chạy

```bash
# 1. Secret (debezium.env phải khớp k8s/backend/secrets/debezium.env)
cp -r k8s/streaming/secrets.example k8s/streaming/secrets   # rồi sửa password

# 2. Image tự build
make kconnect-push TAG=0.1.0

# 3. Apply
kubectl apply -k k8s/streaming
kubectl -n streaming get pods -w
```

k8s không có `depends_on`, thứ tự khởi động làm bằng initContainer: `schema-registry`, `kconnect` đứng ở `Init:0/1` tới khi cluster có đủ 3 broker; `register-connector` chờ `kconnect` và `schema-registry` trả lời rồi mới đăng ký connector.

## Mở UI

| UI | Lệnh | Địa chỉ |
|---|---|---|
| Kafka UI | `kubectl -n streaming port-forward svc/kafka-ui 8086:8080` | http://localhost:8086 |

## Kiểm tra

```bash
# Connector: cả connector và task phải RUNNING
kubectl -n streaming exec deploy/kconnect -- curl -s localhost:8083/connectors/streaming-connector/status

# Dữ liệu đã vào Kafka: log từ simulator, changelog subscription từ Debezium
kubectl -n streaming exec kafka-0 -- kafka-get-offsets --bootstrap-server localhost:9092 --topic mobile-app.event
kubectl -n streaming exec kafka-0 -- kafka-get-offsets --bootstrap-server localhost:9092 --topic mobile-app-dbserver.mobile_app.subscription
```

## Lưu ý

- **Job không sửa được sau khi tạo.** Đổi file Job hoặc secret của nó thì xoá trước: `kubectl -n streaming delete job register-connector`.
- **Connector `RUNNING` nhưng task `FAILED`**: xem mục `trace` trong status. Sửa xong nguyên nhân thì restart task: `kubectl -n streaming exec deploy/kconnect -- curl -s -X POST "localhost:8083/connectors/streaming-connector/restart?includeTasks=true&onlyFailed=true"`.
- **Dừng lâu thì tắt cả minikube** (`minikube stop`). Nếu chỉ tắt `kconnect` mà Postgres vẫn chạy, replication slot giữ WAL tới 2GB rồi bị vô hiệu hoá.
- **Xoá lane**: `kubectl delete -k k8s/streaming` xoá luôn namespace `streaming` và toàn bộ PVC, tức là mất dữ liệu.
