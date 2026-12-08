variable "environment" { type = string }
variable "data_region_enum" { type = string } # US_EAST | EU_CENTRAL | CANADA_CENTRAL
variable "aws_region" { type = string }
variable "worker_image_uri" { type = string }
variable "legacy_service_url" { type = string }
variable "vpc_id" { type = string }
variable "private_subnet_ids" { type = list(string) }

# 1. KMS Key per Region (Strict Data Residency Encryption)
resource "aws_kms_key" "regional_key" {
  description             = "KMS key for ${var.data_region_enum} engagement metadata and queues"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

# 2. DynamoDB: Lightweight Engagement Metadata Index (O(1) UI Read + GSI by Template)
resource "aws_dynamodb_table" "engagement_index" {
  name         = "engagement-metadata-index-${var.environment}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }
  attribute {
    name = "gsi1pk"
    type = "S"
  }
  attribute {
    name = "gsi1sk"
    type = "S"
  }

  global_secondary_index {
    name            = "GSI1-TemplateEngagements"
    hash_key        = "gsi1pk"
    range_key       = "gsi1sk"
    projection_type = "ALL"
  }

  point_in_time_recovery {
    enabled = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.regional_key.arn
  }
}

# 3. DynamoDB: Distributed Idempotency & Lease Store with Automatic TTL Cleanup
resource "aws_dynamodb_table" "idempotency_store" {
  name         = "fanout-idempotency-store-${var.environment}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "idempotencyKey"

  attribute {
    name = "idempotencyKey"
    type = "S"
  }

  ttl {
    attribute_name = "ttlEpochSeconds"
    enabled        = true
  }

  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.regional_key.arn
  }
}

# 4. Regional SQS FIFO Queue + Dead Letter Queue (DLQ)
resource "aws_sqs_queue" "events_dlq" {
  name                        = "template-fanout-events-dlq-${var.environment}.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  message_retention_seconds   = 1209600 # 14 days
  kms_master_key_id           = aws_kms_key.regional_key.arn
}

resource "aws_sqs_queue" "events_queue" {
  name                        = "template-fanout-events-${var.environment}.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  visibility_timeout_seconds  = 900 # 15 minutes for large bursts
  kms_master_key_id           = aws_kms_key.regional_key.arn

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.events_dlq.arn
    maxReceiveCount     = 3
  })
}

# 5. IAM Execution & Task Roles (Least Privilege, Bound to Regional Resources Only)
resource "aws_iam_role" "ecs_task_execution" {
  name = "fanout-ecs-exec-${var.data_region_enum}-${var.environment}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_exec_managed" {
  role       = aws_iam_role.ecs_task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "ecs_task_role" {
  name = "fanout-ecs-task-${var.data_region_enum}-${var.environment}"
  assume_role_policy = aws_iam_role.ecs_task_execution.assume_role_policy
}

resource "aws_iam_role_policy" "worker_permissions" {
  name = "fanout-worker-policy"
  role = aws_iam_role.ecs_task_role.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:Query"]
        Resource = [
          aws_dynamodb_table.engagement_index.arn,
          "${aws_dynamodb_table.engagement_index.arn}/index/*",
          aws_dynamodb_table.idempotency_store.arn
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:SendMessage"]
        Resource = [aws_sqs_queue.events_queue.arn, aws_sqs_queue.events_dlq.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey"]
        Resource = [aws_kms_key.regional_key.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["cloudwatch:PutMetricData"]
        Resource = "*"
      }
    ]
  })
}

# 6. ECS Fargate Cluster, Task Definition & Service with Auto-Scaling
resource "aws_cloudwatch_log_group" "worker_logs" {
  name              = "/ecs/template-fanout-worker-${var.environment}"
  retention_in_days = 30
}

resource "aws_ecs_cluster" "fanout_cluster" {
  name = "template-fanout-cluster-${var.environment}"
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_ecs_task_definition" "worker" {
  family                   = "template-fanout-worker-${var.environment}"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.ecs_task_execution.arn
  task_role_arn            = aws_iam_role.ecs_task_role.arn

  container_definitions = jsonencode([{
    name      = "fanout-worker"
    image     = var.worker_image_uri
    essential = true
    portMappings = [{ containerPort = 8080, protocol = "tcp" }]
    environment = [
      { name = "SPRING_PROFILES_ACTIVE", value = "prod" },
      { name = "FANOUT_REGION", value = var.data_region_enum },
      { name = "DYNAMODB_INDEX_TABLE", value = aws_dynamodb_table.engagement_index.name },
      { name = "DYNAMODB_IDEMPOTENCY_TABLE", value = aws_dynamodb_table.idempotency_store.name },
      { name = "SQS_EVENTS_QUEUE_URL", value = aws_sqs_queue.events_queue.url },
      { name = "SQS_EVENTS_DLQ_URL", value = aws_sqs_queue.events_dlq.url },
      { name = "LEGACY_ENGAGEMENT_SERVICE_URL", value = var.legacy_service_url }
    ]
    healthCheck = {
      command     = ["CMD-SHELL", "wget -qO- http://localhost:8080/actuator/health/readiness || exit 1"]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = 40
    }
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.worker_logs.name
        "awslogs-region"        = var.aws_region
        "awslogs-stream-prefix" = "worker"
      }
    }
  }])
}

resource "aws_security_group" "worker_sg" {
  name        = "fanout-worker-sg-${var.environment}"
  description = "Egress-only security group for regional fan-out worker"
  vpc_id      = var.vpc_id

  egress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_ecs_service" "worker" {
  name                               = "template-fanout-worker"
  cluster                            = aws_ecs_cluster.fanout_cluster.id
  task_definition                    = aws_ecs_task_definition.worker.arn
  desired_count                      = 1
  launch_type                        = "FARGATE"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.worker_sg.id]
    assign_public_ip = false
  }
}

# 7. CloudWatch Alarm: Immediate Alert if Any Task Enters Regional DLQ
resource "aws_cloudwatch_metric_alarm" "dlq_non_empty" {
  alarm_name          = "fanout-dlq-messages-${var.data_region_enum}-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "ApproximateNumberOfMessagesVisible"
  namespace           = "AWS/SQS"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Alert when any engagement fan-out task is routed to the regional DLQ"

  dimensions = {
    QueueName = aws_sqs_queue.events_dlq.name
  }
}

output "events_queue_arn" {
  value = aws_sqs_queue.events_queue.arn
}

data "aws_vpc" "selected" {
  id = var.vpc_id
}

resource "aws_vpc_endpoint" "dynamodb_gateway" {
  vpc_id            = var.vpc_id
  service_name      = "com.amazonaws.${var.aws_region}.dynamodb"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = data.aws_vpc.selected.route_tables
}

resource "aws_security_group" "vpc_endpoints_sg" {
  name        = "fanout-vpce-sg-${var.data_region_enum}-${var.environment}"
  description = "Allow HTTPS from ECS worker SG to AWS Interface VPC Endpoints"
  vpc_id      = var.vpc_id

  ingress {
    from_port       = 443
    to_port         = 443
    protocol        = "tcp"
    security_groups = [aws_security_group.worker_sg.id]
  }
}

locals {
  interface_services = ["sqs", "kms", "ecr.api", "ecr.dkr", "logs"]
}

resource "aws_vpc_endpoint" "interface_endpoints" {
  for_each            = toset(local.interface_services)
  vpc_id              = var.vpc_id
  service_name        = "com.amazonaws.${var.aws_region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = var.private_subnet_ids
  security_group_ids  = [aws_security_group.vpc_endpoints_sg.id]
  private_dns_enabled = true
}

resource "aws_appautoscaling_target" "ecs_worker" {
  max_capacity       = 4
  min_capacity       = 1
  resource_id        = "service/${aws_ecs_cluster.fanout_cluster.name}/${aws_ecs_service.worker.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  service_namespace  = "ecs"
}

resource "aws_appautoscaling_policy" "sqs_backlog_scaling" {
  name               = "fanout-sqs-backlog-scaling-${var.data_region_enum}-${var.environment}"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.ecs_worker.resource_id
  scalable_dimension = aws_appautoscaling_target.ecs_worker.scalable_dimension
  service_namespace  = aws_appautoscaling_target.ecs_worker.service_namespace

  target_tracking_scaling_policy_configuration {
    target_value = 25.0
    customized_metric_specification {
      metric_name = "ApproximateNumberOfMessagesVisible"
      namespace   = "AWS/SQS"
      statistic   = "Maximum"
      dimensions {
        name  = "QueueName"
        value = aws_sqs_queue.events_queue.name
      }
    }
  }
}