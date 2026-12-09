variable "region" {
  description = "AWS region."
  type        = string
  default     = "eu-west-1"
}

variable "environment" {
  description = "Environment name, used in resource names (dev, staging, prod)."
  type        = string
  default     = "dev"
  validation {
    condition     = can(regex("^[a-z0-9-]{2,16}$", var.environment))
    error_message = "Use 2-16 lowercase letters, digits or hyphens."
  }
}

variable "tags" {
  description = "Extra tags for every resource."
  type        = map(string)
  default     = {}
}

variable "vpc_cidr" {
  description = "CIDR of the SkyFlow VPC."
  type        = string
  default     = "10.20.0.0/16"
}

variable "lake_bucket_name" {
  description = "Globally unique S3 bucket name for the data lake. Empty = skyflow-<env>-lake-<account id>."
  type        = string
  default     = ""
}

variable "lake_ia_after_days" {
  description = "Move bronze objects to STANDARD_IA after this many days."
  type        = number
  default     = 30
}

variable "lake_archive_after_days" {
  description = "Move bronze objects to GLACIER_IR after this many days."
  type        = number
  default     = 180
}

variable "db_instance_class" {
  description = "RDS instance class for PostgreSQL."
  type        = string
  default     = "db.t4g.medium"
}

variable "db_allocated_storage_gb" {
  description = "Initial RDS storage (autoscaling up to 5x)."
  type        = number
  default     = 50
}

variable "db_multi_az" {
  description = "Run RDS in Multi-AZ (recommended for prod)."
  type        = bool
  default     = false
}

variable "deletion_protection" {
  description = "Protect RDS and keep a final snapshot on destroy. Turn off only for throwaway environments."
  type        = bool
  default     = true
}

variable "instance_type" {
  description = "EC2 instance type for the Docker Compose host (Airflow, Metabase, optional profiles)."
  type        = string
  default     = "t3.xlarge"
}

variable "root_volume_gb" {
  description = "Root EBS volume size of the compose host."
  type        = number
  default     = 100
}

variable "repo_url" {
  description = "HTTPS git URL of your SkyFlow repository, cloned onto the host at boot. Empty = copy it yourself."
  type        = string
  default     = ""
}

variable "repo_ref" {
  description = "Branch or tag to check out."
  type        = string
  default     = "main"
}

variable "compose_profiles" {
  description = "Optional compose profiles to start (monitoring, lineage, superset, streaming, spark)."
  type        = list(string)
  default     = ["monitoring"]
}

variable "ui_ingress_cidrs" {
  description = "CIDRs allowed to reach the web UIs directly. Default none: use SSM port forwarding instead."
  type        = list(string)
  default     = []
}

variable "opensky_secret_arn" {
  description = "Optional Secrets Manager ARN holding {\"client_id\":..,\"client_secret\":..} for OpenSky."
  type        = string
  default     = ""
}
