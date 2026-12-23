variable "region" {
  type    = string
  default = "ap-southeast-2" # Region của project (settings.aws.com). Region khác bị SCP chặn S3/Glue
}
