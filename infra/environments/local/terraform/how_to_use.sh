# 1. Start Floci
docker compose -f ../../local.docker-compose.yaml up -d floci

# 2. Initialize Terraform (downloads the AWS provider)
cd environments/local/terraform
terraform init

# 3. Preview what will be created
terraform plan

# 4. Apply
terraform apply -auto-approve

# 5. Verify
aws --endpoint-url http://localhost:4566 s3 ls
aws --endpoint-url http://localhost:4566 secretsmanager list-secrets
aws --endpoint-url http://localhost:4566 iam list-roles

# 6. Tear down (removes all local AWS resources)
terraform destroy -auto-approve
