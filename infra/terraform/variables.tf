variable "environment" {
  type        = string
  default     = "prod"
  description = "Deployment environment (staging, prod)"
}

variable "worker_image_uri" {
  type        = string
  description = "ECR image URI for the Java 21 Fan-Out Worker"
}

variable "legacy_service_urls" {
  type = map(string)
  description = "Internal VPC URLs for the legacy engagement service per region"
}