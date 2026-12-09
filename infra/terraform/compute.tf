# Ubuntu 24.04 LTS: Docker's official apt repository supports it (Amazon Linux is not supported).
data "aws_ssm_parameter" "ubuntu" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
}

locals {
  ecr_registry = "${data.aws_caller_identity.current.account_id}.dkr.ecr.${var.region}.amazonaws.com"
  user_data = templatefile("${path.module}/templates/user_data.sh.tftpl", {
    region            = var.region
    repo_url          = var.repo_url
    repo_ref          = var.repo_ref
    profiles          = join(" ", [for p in var.compose_profiles : "--profile ${p}"])
    monitoring        = contains(var.compose_profiles, "monitoring")
    lineage           = contains(var.compose_profiles, "lineage")
    lake_bucket       = aws_s3_bucket.lake.bucket
    db_host           = aws_db_instance.main.address
    db_admin_user     = aws_db_instance.main.username
    db_master_secret  = aws_db_instance.main.master_user_secret[0].secret_arn
    app_secret        = aws_secretsmanager_secret.app.arn
    opensky_secret    = var.opensky_secret_arn
    ecr_registry      = local.ecr_registry
    airflow_image_uri = aws_ecr_repository.images["skyflow-airflow"].repository_url
    superset_image    = aws_ecr_repository.images["skyflow-superset"].repository_url
  })
}

resource "aws_instance" "app" {
  ami                         = data.aws_ssm_parameter.ubuntu.value
  instance_type               = var.instance_type
  subnet_id                   = aws_subnet.public[0].id
  vpc_security_group_ids      = [aws_security_group.app.id]
  iam_instance_profile        = aws_iam_instance_profile.app.name
  user_data                   = local.user_data
  user_data_replace_on_change = false

  metadata_options {
    http_tokens                 = "required" # IMDSv2 only
    http_put_response_hop_limit = 2          # containers reach the instance role through IMDS
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = var.root_volume_gb
    encrypted   = true
  }

  monitoring = true
  tags       = { Name = "${local.name}-app" }

  lifecycle {
    ignore_changes = [ami] # don't replace the host every time Canonical publishes a new AMI
  }
}
