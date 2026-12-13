# k8s/backend

Backend lane trên k8s (minikube, chỉ để học). Hiện có Postgres, tương đương service `postgres` trong [docker-compose.backend.yml](../../docker-compose.backend.yml).

## Cấu trúc

```
k8s/backend/
├── kustomization.yaml        # gom các file, gán namespace, sinh ConfigMap/Secret
├── namespace.yaml            # namespace backend
└── postgres/
    ├── service.yaml          # headless service
    └── statefulset.yaml      # Postgres + PVC 2Gi
```

| Resource | Tên | Ghi chú |
|---|---|---|
| Namespace | `backend` | |
| Secret | `pg-credentials-<hash>` | Sinh từ secretGenerator: password đọc từ `secrets/pg_superuser_password` (gitignore). Nạp vào container qua `envFrom` |
| ConfigMap | `postgres-init-<hash>` | Sinh từ [ddl/postgresql/init.sql](../../ddl/postgresql/init.sql), mount vào `/docker-entrypoint-initdb.d` |
| Service | `postgres` | Headless. DNS: `postgres-0.postgres.backend.svc.cluster.local:5432` |
| StatefulSet | `postgres` | 1 replica, `wal_level=logical` (cho Debezium) |
| PVC | `data-postgres-0` | 2Gi, sinh từ `volumeClaimTemplates` |
