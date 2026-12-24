# Storage của lakehouse lane trên AWS: S3 (thay MinIO) + Glue Data Catalog (thay iceberg-rest).
# State để local (terraform.tfstate, đã gitignore). File này chứa secret key -> không commit.
terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = var.region
}

data "aws_caller_identity" "current" {}

# Tên bucket là duy nhất toàn cầu -> thêm account id
resource "aws_s3_bucket" "lakehouse" {
  bucket        = "mobile-app-lakehouse-${data.aws_caller_identity.current.account_id}"
  force_destroy = true # destroy xoá luôn dữ liệu trong bucket
}

# Iceberg GlueCatalog không tự tạo database khi tạo bảng
resource "aws_glue_catalog_database" "bronze" {
  name = "bronze"
}

resource "aws_glue_catalog_database" "silver" {
  name = "silver"
}

resource "aws_glue_catalog_database" "gold" {
  name = "gold"
}

# minikube không chạy trên AWS nên không gắn IAM role được -> Spark, Trino dùng access key của user này
resource "aws_iam_user" "lakehouse" {
  name = "mobile-app-lakehouse"
}

resource "aws_iam_access_key" "lakehouse" {
  user = aws_iam_user.lakehouse.name
}

resource "aws_iam_user_policy" "lakehouse" {
  name = "lakehouse"
  user = aws_iam_user.lakehouse.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = aws_s3_bucket.lakehouse.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${aws_s3_bucket.lakehouse.arn}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable"]
        Resource = "*"
      },
    ]
  })
}
