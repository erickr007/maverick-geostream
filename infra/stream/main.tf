# Geostream stream: one provisioned Kinesis stream with shard-level metrics, and one EC2 box (SSM only)
# to drive 50k pings/s into it from the same region. The box runs in infra/lake's VPC and subnet.
#
#   cd infra/stream && terraform init && terraform apply
#   terraform apply -var shard_count=64        # resize (Kinesis allows doubling or halving per step)
#   terraform destroy
#
# Needs infra/lake applied in the same account and region: its bucket (replay data) and its VPC.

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

variable "shard_count" {
  type    = number
  default = 16 # ~$0.24/h. 50k pings/s x ~250 B = ~12.5 MB/s, so 13 shards by bytes; records decide the rest
}

variable "instance_type" {
  type    = string
  default = "c7i.2xlarge" # 8 vCPU, 16 GiB: ~$0.36/h on demand in us-east-1
}

provider "aws" {
  region = var.region
  default_tags { tags = { project = "maverick-geostream" } }
}

data "aws_caller_identity" "me" {}

locals {
  lake_bucket = "geostream-lake-${data.aws_caller_identity.me.account_id}"
}

# ---------------------------------------------------------------- the stream

resource "aws_kinesis_stream" "pings" {
  name             = "geostream-pings"
  shard_count      = var.shard_count
  retention_period = 24 # hours; the free default. Longer is $0.02 per shard-hour
  stream_mode_details { stream_mode = "PROVISIONED" }

  # Per-shard CloudWatch metrics, so the hot-shard experiment can see which shard is hot.
  # Billed as custom metrics: about 3 metrics x shards x $0.30/month, pro rata for the hours they exist.
  shard_level_metrics = ["IncomingRecords", "IncomingBytes", "WriteProvisionedThroughputExceeded"]
}

# ---------------------------------------------------------------- network: reuse infra/lake's VPC
# A region allows 5 internet gateways (one per VPC) by default, so this stack doesn't make its own VPC.
# It runs the box in the lake's public subnet, which already routes to the internet (SSM, Kinesis, S3).
# infra/lake must be applied first; it already is, because the replay data lives in its bucket.

data "aws_vpc" "lake" {
  tags = { Name = "geostream-vpc" }
}

data "aws_subnet" "public" {
  vpc_id = data.aws_vpc.lake.id
  tags   = { Name = "geostream-public" }
}

resource "aws_security_group" "worker" {
  name        = "geostream-stream-worker"
  description = "load generator: outbound only"
  vpc_id      = data.aws_vpc.lake.id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ---------------------------------------------------------------- load generator box

data "aws_ami" "al2023" {
  most_recent = true
  owners      = ["amazon"]
  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-x86_64"]
  }
}

resource "aws_iam_role" "worker" {
  name = "geostream-stream-worker"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "ec2.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.worker.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "stream" {
  name = "geostream-stream-access"
  role = aws_iam_role.worker.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["kinesis:PutRecord", "kinesis:PutRecords", "kinesis:DescribeStreamSummary", "kinesis:ListShards",
                    "kinesis:GetShardIterator", "kinesis:GetRecords"]
        Resource = aws_kinesis_stream.pings.arn
      },
      { Effect = "Allow", Action = ["cloudwatch:GetMetricData"], Resource = "*" },
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = "arn:aws:s3:::${local.lake_bucket}"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "arn:aws:s3:::${local.lake_bucket}/*"
      }
    ]
  })
}

resource "aws_iam_instance_profile" "worker" {
  name = "geostream-stream-worker"
  role = aws_iam_role.worker.name
}

resource "aws_instance" "worker" {
  ami                                  = data.aws_ami.al2023.id
  instance_type                        = var.instance_type
  iam_instance_profile                 = aws_iam_instance_profile.worker.name
  subnet_id                            = data.aws_subnet.public.id
  vpc_security_group_ids               = [aws_security_group.worker.id]
  associate_public_ip_address          = true
  instance_initiated_shutdown_behavior = "terminate"
  root_block_device {
    volume_size = 60 # GiB: one simulated day of pings (~4.5 GB) plus room to sort it
    volume_type = "gp3"
  }
  user_data = <<-EOT
    #!/bin/bash
    dnf install -y python3.11 python3.11-pip git
    mkdir -p /data && chown ec2-user /data
  EOT
  tags = { Name = "geostream-stream-worker" }

  # The AMI lookup returns the newest Amazon Linux image on every plan. Without this, a new image
  # release makes Terraform replace the box, and its disk (generated data, results) goes with it.
  lifecycle {
    ignore_changes = [ami, user_data]
  }
}

output "stream" { value = aws_kinesis_stream.pings.name }
output "lake_bucket" { value = local.lake_bucket }
output "connect" { value = "aws ssm start-session --target ${aws_instance.worker.id} --region ${var.region}" }
