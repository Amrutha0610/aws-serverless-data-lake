# Deploying to AWS

> **These steps have not been run against a real AWS account.** The Terraform code was validated, and
> everything except Redshift was created in a simulator. Expect to fix details such as permissions.

## What it costs

Prices for US East (N. Virginia), December 2026. Check the current prices before you deploy.

| Service | Price | Small demo |
|---|---|---|
| Glue 6.0 | About $0.31 per DPU-hour, 1 minute minimum | About $0.06 per run: 2 jobs, 2 DPUs, 3 minutes each (assumed) |
| Athena | $5 per TB scanned, 10 MB minimum | Well under a cent per query |
| Redshift Serverless (optional) | $0.375 per RPU-hour, 60 seconds minimum | $1.50 per hour of use at 4 RPUs |
| S3, Step Functions, SNS, Lambda | Per request and GB | A few cents at most |
| Secrets Manager (only with Redshift) | Per secret and month | Under $1 a month |

Built-in limits: the schedule and Redshift are off by default, Glue jobs stop after 15 minutes,
Athena queries stop at 1 GB, and Redshift stops after 2 RPU-hours a day (about $0.75). The budget
alert only sends an email. It does not stop spending.

## Deploy

You need Terraform 1.10 or later, the AWS CLI, and an AWS profile that may create these resources.
Never put access keys in this repository.

```bash
cd terraform
terraform init
terraform plan -out plan.out -var alert_email=you@example.com -var force_destroy=true
terraform apply plan.out
```

Read the plan before applying it. Add `-var enable_redshift=true` only if you want the warehouse.
Terraform state is stored in a local file here. A team should use a remote backend with encryption.

## Run

```bash
BUCKET=$(terraform output -raw bucket)
MACHINE=$(terraform output -raw state_machine_arn)
cd ..
python scripts/write_sample_files.py data
aws s3 cp data/raw "s3://$BUCKET/raw" --recursive

aws stepfunctions start-execution --state-machine-arn "$MACHINE" \
    --input '{"ingest_date": "2025-03-03"}'
```

Wait for the run to finish in the Step Functions console, then start the next date, up to
2025-03-07. Then open Athena, choose the `parcel-lake` workgroup, and run the saved queries.

## Remove everything

```bash
cd terraform
terraform destroy -var force_destroy=true
```

`force_destroy` deletes the bucket with all its data. Afterwards, check the Billing console the next
day, and delete the `/aws-glue/` log groups in CloudWatch, which Glue creates itself.
