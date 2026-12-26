#!/usr/bin/env bash
# Checks the Terraform code without an AWS account:
#   1. format and validate all of it
#   2. create it in the simulator, except Redshift and terraform/state_machine.tf
#   3. check the workflow definition separately
#   4. destroy it again, except the saved Athena queries, which the simulator cannot delete
# Needs: docker compose up -d moto, with an empty simulator, and Python with boto3
set -euo pipefail
cd "$(dirname "$0")/.."

export SIMULATOR_URL=${SIMULATOR_URL:-http://localhost:5000}
work=$(mktemp -d)
cleanup() {
    # Files made in the container belong to root, so they are deleted there too.
    docker run --rm -v "$work:/work" --entrypoint find hashicorp/terraform:1.17.3 \
        /work -mindepth 1 -delete
    rm -rf "$work"
}
trap cleanup EXIT
cp -r terraform src glue sql "$work/"

terraform() {
    # Some S3 calls put the account number (the simulator's is 123456789012) in the host name.
    timeout 300 docker run --rm --network host --add-host 123456789012.localhost:127.0.0.1 \
        -v "$work:/work" -v parcel-lake-terraform:/plugins \
        -e TF_PLUGIN_CACHE_DIR=/plugins -e AWS_ENDPOINT_URL="$SIMULATOR_URL" \
        -e TF_IN_AUTOMATION=1 -w /work/terraform hashicorp/terraform:1.17.3 "$@"
}

terraform fmt -check -diff
terraform init -input=false -no-color >/dev/null
terraform validate -no-color

# Terraform merges *_override.tf files over the normal configuration.
cp local/simulator_override.tf "$work/terraform/"
rm "$work/terraform/state_machine.tf"
cat > "$work/terraform/definition.tf" <<'EOF'
output "workflow_definition" {
  value = local.workflow_definition
}
EOF
terraform apply -input=false -auto-approve -no-color -var force_destroy=true > "$work/apply.log" ||
    { tail -30 "$work/apply.log"; exit 1; }
grep "Apply complete" "$work/apply.log"

terraform output -raw workflow_definition | python3 scripts/check_workflow.py

terraform state rm aws_athena_named_query.report >/dev/null
terraform destroy -input=false -auto-approve -no-color -var force_destroy=true |
    grep "Destroy complete"
