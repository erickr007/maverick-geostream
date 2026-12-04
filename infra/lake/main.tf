# Geostream lake: S3 bucket, Glue database, Athena workgroup with a scan cap, a small VPC,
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

# ---------------------------------------------------------------- network (own VPC, so the box never
# depends on the account's default VPC; no inbound rules at all: SSM works over outbound HTTPS)

# Put the subnet in a zone that actually offers the instance type (not every us-east-1 zone has c7i).
data "aws_ec2_instance_type_offerings" "worker" {
  location_type = "availability-zone"
  filter {
    name   = "instance-type"
    values = [var.instance_type]
  }
}

resource "aws_vpc" "geostream" {
  cidr_block           = "10.42.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "geostream-vpc" }
}

resource "aws_internet_gateway" "geostream" {
  vpc_id = aws_vpc.geostream.id
  tags   = { Name = "geostream-igw" }
}

resource "aws_subnet" "public" {
  vpc_id                  = aws_vpc.geostream.id
  cidr_block              = "10.42.0.0/24"
  availability_zone       = sort(data.aws_ec2_instance_type_offerings.worker.locations)[0]
  map_public_ip_on_launch = true
  tags                    = { Name = "geostream-public" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.geostream.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.geostream.id
  }
  tags = { Name = "geostream-public" }
}

resource "aws_route_table_association" "public" {
  subnet_id      = aws_subnet.public.id
  route_table_id = aws_route_table.public.id
}

resource "aws_security_group" "worker" {
  name        = "geostream-worker"
  description = "geostream worker: outbound only (SSM, S3, package repos)"
  vpc_id      = aws_vpc.geostream.id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  tags = { Name = "geostream-worker" }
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
  subnet_id              = aws_subnet.public.id
  vpc_security_group_ids = [aws_security_group.worker.id]
  associate_public_ip_address = true # the SSM agent must reach the SSM endpoints over the internet
  depends_on             = [aws_route_table_association.public] # route to the internet exists before boot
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
