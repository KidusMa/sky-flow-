resource "aws_db_subnet_group" "main" {
  name       = local.name
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_db_parameter_group" "pg16" {
  name   = "${local.name}-pg16"
  family = "postgres16"
  parameter {
    name  = "rds.force_ssl"
    value = "1"
  }
  parameter {
    name  = "log_min_duration_statement"
    value = "2000"
  }
}

# One instance hosts the Airflow, Metabase, Superset and Marquez metadata DBs plus the warehouse
# (same layout as the compose Postgres). The admin password is generated and kept by RDS in
# Secrets Manager; the per-service passwords live in the "app" secret below.
resource "aws_db_instance" "main" {
  identifier                      = local.name
  engine                          = "postgres"
  engine_version                  = "16"
  instance_class                  = var.db_instance_class
  allocated_storage               = var.db_allocated_storage_gb
  max_allocated_storage           = var.db_allocated_storage_gb * 5
  storage_type                    = "gp3"
  storage_encrypted               = true
  db_name                         = "postgres"
  username                        = "skyflow_admin"
  manage_master_user_password     = true
  db_subnet_group_name            = aws_db_subnet_group.main.name
  vpc_security_group_ids          = [aws_security_group.db.id]
  parameter_group_name            = aws_db_parameter_group.pg16.name
  publicly_accessible             = false
  multi_az                        = var.db_multi_az
  backup_retention_period         = 7
  backup_window                   = "02:00-03:00"
  maintenance_window              = "sun:03:30-sun:04:30"
  auto_minor_version_upgrade      = true
  performance_insights_enabled    = true
  enabled_cloudwatch_logs_exports = ["postgresql"]
  copy_tags_to_snapshot           = true
  deletion_protection             = var.deletion_protection
  skip_final_snapshot             = !var.deletion_protection
  final_snapshot_identifier       = var.deletion_protection ? "${local.name}-final" : null
}

# Passwords for the service roles created by docker/postgres/init-databases.sh.
locals {
  app_secrets = ["airflow_db", "metabase_db", "superset_db", "marquez_db", "warehouse", "bi_reader",
  "superset_admin", "superset_secret_key", "airflow_jwt_secret", "metabase_admin"]
}

resource "random_password" "app" {
  for_each = toset(local.app_secrets)
  length   = 32
  special  = false # used inside connection URLs and SQL literals
}

resource "aws_secretsmanager_secret" "app" {
  name                    = "${local.name}/app"
  description             = "SkyFlow service passwords (read at boot by the compose host)"
  recovery_window_in_days = 7
}

resource "aws_secretsmanager_secret_version" "app" {
  secret_id     = aws_secretsmanager_secret.app.id
  secret_string = jsonencode({ for k in local.app_secrets : k => random_password.app[k].result })
}
