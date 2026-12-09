.PHONY: up up-all down demo test lint docs dictionary superset spark-backfill tf-check ecr-push
up:        ; cp -n .env.example .env || true; docker compose up -d --build
up-all:    ; cp -n .env.example .env || true; docker compose --profile monitoring --profile lineage \
             --profile superset --profile streaming up -d --build
down:      ; docker compose --profile monitoring --profile lineage --profile superset \
             --profile streaming --profile spark --profile minio down
demo:      ; docker compose exec airflow-scheduler skyflow demo-data --days 7 && \
             docker compose exec airflow-scheduler skyflow silver --days-back 7 && \
             docker compose exec airflow-scheduler airflow dags trigger skyflow_06_dbt_gold
superset:  ; docker compose --profile superset up -d --build superset && \
             docker compose --profile superset run --rm superset-provision
spark-backfill: ; docker compose --profile spark up -d spark-master spark-worker && \
             docker compose --profile spark run --rm spark-backfill
test:      ; pytest
lint:      ; ruff check . && ruff format --check .
docs:      ; mkdocs serve
dictionary: ; python scripts/generate_data_dictionary.py
tf-check:  ; cd infra/terraform && terraform fmt -check -recursive && terraform init -backend=false && terraform validate
# Push images to the ECR repositories created by Terraform (needs AWS credentials), e.g.
#   make ecr-push REGISTRY=123456789012.dkr.ecr.eu-west-1.amazonaws.com PREFIX=skyflow-dev
ecr-push:  ; aws ecr get-login-password | docker login --username AWS --password-stdin $(REGISTRY) && \
             docker compose --profile superset build airflow-init superset && \
             docker tag skyflow-airflow:latest $(REGISTRY)/$(PREFIX)/skyflow-airflow:latest && \
             docker tag skyflow-superset:latest $(REGISTRY)/$(PREFIX)/skyflow-superset:latest && \
             docker push $(REGISTRY)/$(PREFIX)/skyflow-airflow:latest && \
             docker push $(REGISTRY)/$(PREFIX)/skyflow-superset:latest
