output "lake_bucket" {
  description = "S3 data lake bucket (SKYFLOW_LAKE_BUCKET)."
  value       = aws_s3_bucket.lake.bucket
}

output "rds_endpoint" {
  description = "PostgreSQL host (PG_HOST)."
  value       = aws_db_instance.main.address
}

output "rds_master_secret_arn" {
  description = "Secrets Manager ARN of the RDS admin credentials (managed by RDS)."
  value       = aws_db_instance.main.master_user_secret[0].secret_arn
}

output "app_secret_arn" {
  description = "Secrets Manager ARN of the service passwords."
  value       = aws_secretsmanager_secret.app.arn
}

output "ecr_repositories" {
  description = "ECR repository URLs for the Airflow and Superset images."
  value       = { for k, r in aws_ecr_repository.images : k => r.repository_url }
}

output "instance_id" {
  description = "Compose host instance id (connect with SSM)."
  value       = aws_instance.app.id
}

output "ssm_port_forward_examples" {
  description = "Open the UIs on localhost through Session Manager (needs the session-manager-plugin)."
  value = { for name, port in local.ui_ports : name =>
    "aws ssm start-session --region ${var.region} --target ${aws_instance.app.id} --document-name AWS-StartPortForwardingSession --parameters portNumber=${port},localPortNumber=${port}"
  }
}
