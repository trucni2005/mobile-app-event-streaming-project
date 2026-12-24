# k8s/backend

Backend lane trên k8s (minikube, chỉ để học). Gồm Postgres và simulator. Simulator gửi log (install, ad revenue) thẳng vào Kafka ở [k8s/streaming](../streaming/README.md), còn subscription thì ghi vào Postgres.

## Cấu trúc

```
k8s/backend/
├── kustomization.yaml        # gom các file, gán namespace, sinh ConfigMap/Secret
├── namespace.yaml            # namespace backend
├── secrets/                  # gitignore, copy từ secrets.example/ rồi sửa password
├── secrets.example/          # mẫu: pg.env, simulator.env, debezium.env
├── postgres/
│   ├── init.sql              # DDL bảng mobile_app.subscription
│   ├── roles.sql             # user least-privilege cho simulator & debezium
│   ├── service.yaml          # headless service
│   └── statefulset.yaml      # Postgres + PVC 2Gi
└── simulator/
    ├── service.yaml          # ClusterIP service, port 8000
    └── deployment.yaml       # FastAPI sinh event: log → Kafka, subscription → Postgres
```

| Resource | Tên | Ghi chú |
|---|---|---|
| Namespace | `backend` | |
| Secret | `pg-credentials-<hash>` | Từ `secrets/pg.env`: `POSTGRES_USER`, `POSTGRES_DB`, `POSTGRES_PASSWORD` (superuser) |
| Secret | `simulator-credentials-<hash>` | Từ `secrets/simulator.env`: `PG_USER`, `PG_PASSWORD`. Simulator và Postgres (cho `roles.sql`) cùng đọc |
| Secret | `debezium-credentials-<hash>` | Từ `secrets/debezium.env`: `PG_DEBEZIUM_USER`, `PG_DEBEZIUM_PASSWORD`. Postgres đọc cho `roles.sql` |
| ConfigMap | `postgres-init-<hash>` | `init.sql` + `roles.sql`, mount vào `/docker-entrypoint-initdb.d` |
| Service | `postgres` | Headless. DNS: `postgres-0.postgres.backend.svc.cluster.local:5432` |
| StatefulSet | `postgres` | 1 replica, `wal_level=logical` (cho Debezium) |
| PVC | `data-postgres-0` | 2Gi, sinh từ `volumeClaimTemplates` |
| Service | `simulator` | ClusterIP. DNS: `simulator.backend.svc.cluster.local:8000` |
| Secret | `ghcr-pull` | Tạo bằng `make ghcr-pull-secret` (không qua kustomize), để pull image private từ GHCR |
| Deployment | `simulator` | 1 replica, image `ghcr.io/<user>/simulator:<tag>`, secret nạp qua `envFrom` |

## Chạy

```bash
# 1. Secret
cp -r k8s/backend/secrets.example k8s/backend/secrets   # rồi sửa password

# 2. Apply cả lane (tạo namespace backend)
kubectl apply -k k8s/backend

# 3. Secret để pull image simulator từ GHCR (cần GHCR_USER, GHCR_PULL_TOKEN trong .env).
#    Trước bước này pod simulator báo ImagePullBackOff, có secret thì k8s tự pull lại.
make ghcr-pull-secret
```

Lần đầu PVC còn trống, Postgres tự chạy `init.sql` rồi `roles.sql`. Nếu PVC đã có data từ trước, script init bị bỏ qua, phải chạy `roles.sql` bằng tay **một lần** (chạy lại sẽ lỗi `already exists`):

```bash
kubectl -n backend exec postgres-0 -- psql -U postgres -f /docker-entrypoint-initdb.d/roles.sql
```

## Kiểm tra

```bash
kubectl -n backend get pods
kubectl -n backend logs deploy/simulator --tail=5
kubectl -n backend exec postgres-0 -- psql -U postgres -c "select status, auto_renew, count(*) from mobile_app.subscription group by 1, 2"

# gọi API simulator từ máy: http://localhost:8000/docs
kubectl -n backend port-forward svc/simulator 8000:8000
```

## Lưu ý

- Dùng `kubectl apply -k`, không dùng `-f`: `-f` không sinh Secret/ConfigMap, Deployment sẽ trỏ tới secret không tồn tại (`CreateContainerConfigError`).
- Đổi password trong `secrets/` chỉ cập nhật Secret. Role đã tạo trong Postgres phải `ALTER ROLE ... PASSWORD` bằng tay.
- **Simulator cần streaming lane** để gửi log. Kafka chưa chạy thì log dồn trong buffer của producer (quá 5 phút thì bỏ, in `delivery failed`), luồng subscription vẫn chạy bình thường.
- Sửa code simulator: `make simulator-push TAG=x.y.z` rồi đổi tag `image:` trong `simulator/deployment.yaml` và apply lại.
