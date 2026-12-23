output "bucket" {
  value = aws_s3_bucket.lakehouse.bucket
}

output "region" {
  value = var.region
}

output "access_key_id" {
  value = aws_iam_access_key.lakehouse.id
}

# sensitive: không in ra khi apply. Xem: terraform -chdir=infra output -raw secret_access_key
output "secret_access_key" {
  value     = aws_iam_access_key.lakehouse.secret
  sensitive = true
}
