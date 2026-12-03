# Geostream lake: S3 bucket, Glue database, Athena workgroup with a scan cap,
# and one EC2 box (reached through SSM, no SSH keys) to generate and re-lay the data.
#
#   cd infra/lake && terraform init && terraform apply
#   terraform destroy      # when you are done with the lake (empty the bucket first, or set force_destroy)

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "instance_type" {
  type    = string
  default = "c7i.4xlarge" # 16 vCPU, 32 GiB: ~$0.71/h on demand in us-east-1
}

variable "scan_cutoff_gb" {
  type    = number
  default = 100 # any single Athena query that would scan more than this is cancelled
}

provider "aws" {
  region = var.region
  default_tags { tags = { project = "maverick-geostream" } }
}

data "aws_caller_identity" "me" {}

locals {
  bucket = "geostream-lake-${data.aws_caller_identity.me.account_id}"
}

# ---------------------------------------------------------------- storage

resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = true # lab data only: lets `terraform destroy` remove a non-empty bucket
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "geostream-expire-athena-results"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 7 }
  }
  rule {
    id     = "geostream-abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
}

# ---------------------------------------------------------------- catalog + query engine

resource "aws_glue_catalog_database" "geostream" {
  name = "geostream"
}

resource "aws_athena_workgroup" "geostream" {
  name          = "geostream"
  force_destroy = true
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.scan_cutoff_gb * 1024 * 1024 * 1024
    engine_version { selected_engine_version = "Athena engine version 3" }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
    }
  }
}

# ---------------------------------------------------------------- EC2 worker (SSM only)

data "aws_ami" "al2023" {
  most_recent = true
  owners      = ["amazon"]
  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

resource "aws_iam_role" "worker" {
  name = "geostream-worker"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "ec2.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.worker.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "lake" {
  name = "geostream-lake-access"
  role = aws_iam_role.worker.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = aws_s3_bucket.lake.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
        Resource = "${aws_s3_bucket.lake.arn}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults",
                    "athena:GetQueryRuntimeStatistics", "athena:StopQueryExecution", "athena:GetWorkGroup"]
        Resource = aws_athena_workgroup.geostream.arn
      },
      {
        Effect   = "Allow"
        Action   = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:CreateTable",
                    "glue:UpdateTable", "glue:DeleteTable", "glue:GetPartition", "glue:GetPartitions",
                    "glue:BatchCreatePartition", "glue:BatchGetPartition", "glue:CreatePartition",
                    "glue:BatchDeletePartition"]
        Resource = ["arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:catalog",
                    "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:database/geostream",
                    "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:table/geostream/*"]
      }
    ]
  })
}

resource "aws_iam_instance_profile" "worker" {
  name = "geostream-worker"
  role = aws_iam_role.worker.name
}

resource "aws_instance" "worker" {
  ami                    = data.aws_ami.al2023.id
  instance_type          = var.instance_type
  iam_instance_profile   = aws_iam_instance_profile.worker.name
  instance_initiated_shutdown_behavior = "terminate" # `sudo shutdown -h now` ends the bill
  root_block_device {
    volume_size = 300 # GiB gp3: 32 GB base + 4 layouts + sort spill space
    volume_type = "gp3"
    throughput  = 500
    iops        = 6000
  }
  user_data = <<-EOT
    #!/bin/bash
    dnf install -y python3.11 python3.11-pip git
    mkdir -p /data && chown ec2-user /data
  EOT
  tags = { Name = "geostream-worker" }
}

output "bucket" { value = aws_s3_bucket.lake.bucket }
output "workgroup" { value = aws_athena_workgroup.geostream.name }
output "instance_id" { value = aws_instance.worker.id }
output "connect" { value = "aws ssm start-session --target ${aws_instance.worker.id} --region ${var.region}" }
