# Deploying to AWS with Terraform

`infra/terraform/` turns the compose stack into a small production deployment:

```mermaid
flowchart LR
    subgraph VPC["VPC 10.20.0.0/16"]
        subgraph Public["public subnets (2 AZ)"]
            EC2["EC2 compose host<br/>Ubuntu 24.04, Docker<br/>Airflow, Metabase, optional profiles<br/>IMDSv2, no SSH"]
        end
        subgraph Private["private subnets (2 AZ)"]
            RDS[("RDS PostgreSQL 16<br/>encrypted, SSL forced, backups")]
        end
        EP["S3 gateway endpoint"]
    end
    S3[("S3 lake bucket<br/>versioned, KMS, TLS-only,<br/>lifecycle tiering")]
    SM["Secrets Manager<br/>RDS admin (managed) +<br/>service passwords"]
    ECR["ECR<br/>skyflow-airflow, skyflow-superset"]
    YOU["You"] -- "SSM Session Manager<br/>port forwarding" --> EC2
    EC2 --> EP --> S3
    EC2 --> RDS
    EC2 --> SM
    EC2 --> ECR
```

| File | Resources |
|---|---|
| `network.tf` | VPC, 2 public and 2 private subnets, IGW, route tables, S3 gateway endpoint, security groups (DB reachable only from the host; UI ports closed unless `ui_ingress_cidrs` is set) |
| `storage.tf` | S3 lake (versioning, SSE-KMS with bucket key, public access block, TLS-only policy, bronze → STANDARD_IA (30 d) → GLACIER_IR (180 d), old versions expire after 30 d), ECR repositories with scan on push |
| `database.tf` | RDS PostgreSQL 16 (gp3, encrypted, storage autoscaling, Performance Insights, 7-day backups, `rds.force_ssl`, optional Multi-AZ, deletion protection with final snapshot), service passwords in Secrets Manager |
| `iam.tf` | instance role: SSM core, lake read/write, ECR pull, read the two secrets only |
| `compute.tf` + `templates/user_data.sh.tftpl` | EC2 host that installs Docker from Docker's apt repo, clones your repo, renders `.env` from Secrets Manager, and runs the stack as a systemd unit |

## Deploy

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars    # set region, repo_url, profiles
terraform init
terraform plan -out tf.plan
terraform apply tf.plan
```

Optional: push prebuilt images instead of building on the host.

```bash
make ecr-push REGISTRY=<account>.dkr.ecr.<region>.amazonaws.com PREFIX=skyflow-dev
```

Open the UIs through Session Manager (`terraform output ssm_port_forward_examples`):

```bash
aws ssm start-session --target <instance id> --document-name AWS-StartPortForwardingSession \
  --parameters portNumber=8080,localPortNumber=8080        # Airflow on http://localhost:8080
```

## How the stack runs on AWS

The same `docker-compose.yml` is used. The bootstrap writes these settings into `.env`:

| Setting | Value |
|---|---|
| `PG_HOST`, `PG_ADMIN_USER`, `POSTGRES_PASSWORD` | the RDS endpoint and its managed admin secret; `db-bootstrap` creates every role and database there (tested as a non-superuser admin, as on RDS) |
| `SKYFLOW__STORAGE__BACKEND=s3`, `SKYFLOW_LAKE_BUCKET` | lake on S3. pyarrow, delta-rs and DuckDB all use the instance role, so no keys are stored |
| service passwords | from the `skyflow-<env>/app` secret, re-read on every service start |
| `SKYFLOW_MONITORING`, `OPENLINEAGE_URL` | set from `compose_profiles` |

The compose file's own Postgres container still starts on the host but is unused once `PG_HOST`
points at RDS.

## Cost (eu-west-1, on-demand, approximate)

| Item | Monthly |
|---|---|
| EC2 t3.xlarge | ~$135 |
| RDS db.t4g.medium single-AZ, 50 GB gp3 | ~$60 |
| S3 + requests (tens of GB) | < $5 |
| Secrets Manager, ECR, CloudWatch | ~$5 |

Use a smaller instance for a demo, and Multi-AZ RDS plus remote Terraform state for production.

## Validation status

`terraform fmt` and `terraform validate` pass with Terraform 1.17.3, AWS provider 6.75 and random
provider 3.9, and CI runs both. The rendered boot script passes `bash -n`. **It has not been
applied to a real AWS account from here**, so run `terraform plan` and review it before applying.
