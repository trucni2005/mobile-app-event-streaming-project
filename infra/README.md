# infra

Terraform cho storage của lakehouse lane: S3 (thay MinIO) + Glue Data Catalog (thay iceberg-rest). Spark, Trino vẫn chạy trên minikube, gọi ra AWS bằng access key của IAM user `mobile-app-lakehouse`.

| File | Nội dung |
|---|---|
| `main.tf` | S3 bucket, Glue database `bronze`, `silver`, `gold`, IAM user + access key + policy |
| `variables.tf` | `region` |
| `outputs.tf` | Tên bucket, region, access key (cho `make aws-secrets`) |

## Chạy

```bash
aws login                      # hoặc aws configure. Kiểm tra: aws sts get-caller-identity
make tf-init
make tf-plan                   # đọc kỹ trước khi apply
make tf-apply
make aws-secrets               # ghi k8s/lakehouse/secrets/aws.env
make spark-push TAG=0.1.0 && make ghcr-pull-secret && make lakehouse-up
```

Học xong: `make tf-destroy` (xoá luôn dữ liệu trong bucket).

## Lưu ý

- `terraform.tfstate` nằm ở `infra/`, chứa secret key, đã gitignore.
- Nên tự tạo Budget alert trên AWS console trước khi apply.
