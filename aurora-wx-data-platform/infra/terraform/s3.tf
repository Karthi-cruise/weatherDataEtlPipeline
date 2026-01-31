# AURORA-WX Data Lake S3 buckets
variable "project" {
  default = "aurora-wx"
}

resource "aws_s3_bucket" "datalake" {
  bucket = "${var.project}-datalake-${var.environment}"
  tags = {
    Name = "AURORA-WX Data Lake"
  }
}

resource "aws_s3_bucket_versioning" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    id     = "raw-expire"
    status = "Enabled"
    filter {
      prefix = "raw/"
    }
    expiration {
      days = 90
    }
  }

  rule {
    id     = "curated-ia"
    status = "Enabled"
    filter {
      prefix = "curated/"
    }
    transition {
      days          = 180
      storage_class = "STANDARD_IA"
    }
  }
}
