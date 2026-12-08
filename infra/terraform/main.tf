module "us_data_plane" {
  source             = "./modules/regional_data_plane"
  providers          = { aws = aws.us }
  environment        = var.environment
  data_region_enum   = "US_EAST"
  aws_region         = "us-east-1"
  worker_image_uri   = var.worker_image_uri
  legacy_service_url = var.legacy_service_urls["US_EAST"]
  vpc_id             = "vpc-us-east-prod"
  private_subnet_ids = ["subnet-us-1a", "subnet-us-1b"]
}

module "eu_data_plane" {
  source             = "./modules/regional_data_plane"
  providers          = { aws = aws.eu }
  environment        = var.environment
  data_region_enum   = "EU_CENTRAL"
  aws_region         = "eu-central-1"
  worker_image_uri   = var.worker_image_uri
  legacy_service_url = var.legacy_service_urls["EU_CENTRAL"]
  vpc_id             = "vpc-eu-central-prod"
  private_subnet_ids = ["subnet-eu-1a", "subnet-eu-1b"]
}

module "ca_data_plane" {
  source             = "./modules/regional_data_plane"
  providers          = { aws = aws.ca }
  environment        = var.environment
  data_region_enum   = "CANADA_CENTRAL"
  aws_region         = "ca-central-1"
  worker_image_uri   = var.worker_image_uri
  legacy_service_url = var.legacy_service_urls["CANADA_CENTRAL"]
  vpc_id             = "vpc-ca-central-prod"
  private_subnet_ids = ["subnet-ca-1a", "subnet-ca-1b"]
}

module "global_control_plane" {
  source      = "./modules/global_control_plane"
  providers   = { aws = aws.global }
  environment = var.environment

  regional_queue_arns = {
    US_EAST        = module.us_data_plane.events_queue_arn
    EU_CENTRAL     = module.eu_data_plane.events_queue_arn
    CANADA_CENTRAL = module.ca_data_plane.events_queue_arn
  }
}