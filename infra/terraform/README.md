# SkyFlow on AWS (Terraform)

VPC, S3 data lake, RDS PostgreSQL 16, ECR, Secrets Manager and an EC2 Docker Compose host.
Full guide: [docs/deployment_aws.md](../../docs/deployment_aws.md).

```bash
cp terraform.tfvars.example terraform.tfvars
terraform init && terraform plan -out tf.plan && terraform apply tf.plan
```

`deletion_protection = true` (default) keeps RDS from being destroyed and takes a final snapshot.
The lake bucket is never force-destroyed. Empty it on purpose first.
