variable "environment" { type = string }
variable "regional_queue_arns" { type = map(string) }

# 1. Immutable WORM S3 Bucket for March-to-November Regulatory Audit Summaries
resource "aws_s3_bucket" "audit_summaries" {
  bucket              = "caseware-template-audit-summaries-${var.environment}"
  object_lock_enabled = true
}

resource "aws_s3_bucket_versioning" "audit_summaries" {
  bucket = aws_s3_bucket.audit_summaries.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_object_lock_configuration" "audit_summaries" {
  bucket = aws_s3_bucket.audit_summaries.id
  rule {
    default_retention {
      mode = "GOVERNANCE"
      days = 2555 # 7 years regulatory retention
    }
  }
}

resource "aws_s3_bucket_public_access_block" "audit_summaries" {
  bucket                  = aws_s3_bucket.audit_summaries.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_policy" "audit_summaries_lock" {
  bucket = aws_s3_bucket.audit_summaries.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "DenyPermanentDeleteAndLockBypass"
        Effect    = "Deny"
        Principal = "*"
        Action = [
          "s3:DeleteObjectVersion",
          "s3:BypassGovernanceRetention"
        ]
        Resource = "${aws_s3_bucket.audit_summaries.arn}/*"
      }
    ]
  })
}

# 2. Global EventBridge Bus for Product Template Publish / Withdrawal Events
resource "aws_cloudwatch_event_bus" "template_events" {
  name = "caseware-template-lifecycle-${var.environment}"
}

resource "aws_cloudwatch_event_rule" "fanout_broadcast" {
  name           = "broadcast-template-events-to-regions"
  event_bus_name = aws_cloudwatch_event_bus.template_events.name

  event_pattern = jsonencode({
    source      = ["caseware.product-templates"]
    detail-type = ["TemplatePublished", "TemplateWithdrawn"]
  })
}

# 3. Cross-Region Delivery Targets to Regional SQS FIFO Queues
resource "aws_cloudwatch_event_target" "regional_targets" {
  for_each       = var.regional_queue_arns
  rule           = aws_cloudwatch_event_rule.fanout_broadcast.name
  event_bus_name = aws_cloudwatch_event_bus.template_events.name
  target_id      = "target-${each.key}"
  arn            = each.value

  sqs_target {
    message_group_id = "$.detail.templateId"
  }
}

output "event_bus_arn" {
  value = aws_cloudwatch_event_bus.template_events.arn
}

output "audit_bucket_name" {
  value = aws_s3_bucket.audit_summaries.id
}