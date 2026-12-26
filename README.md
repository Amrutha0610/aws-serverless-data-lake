# AWS Serverless Data Lake

Daily files from parcel depots become reliable delivery reports: S3 for storage, Glue for
processing, Athena for queries, and optionally Redshift. The whole pipeline can be run on one
computer, without an AWS account.

> **Independent portfolio project.** All data is synthetic. The project was tested with simulated
> AWS services and **has not been deployed to a real AWS account**. See
> [what was tested](#what-was-tested-and-what-was-not).

## The problem

A fictional parcel carrier receives two kinds of files from its depots every day: shipments (CSV)
and tracking scans (JSON). Managers want to know which depots and routes deliver on time. The files
make that hard:

- scans arrive days late, or before the shipment they belong to;
- files are sent twice;
- rows are corrected later, and a correction can move a row to another date;
- some rows are unusable, and a job can fail halfway through.

## The solution

```mermaid
flowchart LR
    F[Daily files] --> R[(S3 raw)]
    R --> J1[Glue job:<br/>validate, deduplicate]
    J1 -. unusable rows .-> Q[(S3 quarantine)]
    J1 --> P[(S3 processed)]
    P --> J2[Glue job:<br/>business tables]
    J2 --> C[(S3 curated)]
    C --> A[Athena]
    C --> W[(Redshift Serverless)]
```

Step Functions runs the steps, retries them and sends an alert when a run fails.

| Requirement | How it is met |
|---|---|
| Data zones | Raw files never change; processed and curated tables are partitioned Parquet |
| Catalog | The jobs register tables and partitions in the Glue Data Catalog, without a crawler |
| No half-written data | Each run writes to a new folder, then points the partition at it |
| Late and corrected rows | Only the affected dates are rebuilt, including the date a row moved away from |
| Failures | Every step can be repeated, and the affected dates are recorded before publishing |
| Validation | Unusable rows are quarantined with reasons; too many of them stop the run |
| Cost control | Redshift and the schedule are off by default; jobs and queries have limits |

[docs/architecture.md](docs/architecture.md) explains the decisions and their trade-offs.

## Technology

Python, PySpark 4.1 (AWS Glue 6.0), SQL, Amazon S3, Glue Data Catalog, Athena, Redshift Serverless,
Step Functions, Lambda, Terraform, Docker, pytest and GitHub Actions.

## Quick start (local, free)

You need Docker with Compose, Python 3.12, Java 17 and about 4 GB of free memory. On Windows, use
WSL2. The first run downloads about 630 MB of S3 libraries for Spark.

```bash
git clone https://github.com/Amrutha0610/aws-serverless-data-lake.git
cd aws-serverless-data-lake
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt && pip install --no-deps -e .

bash scripts/init_env.sh                  # creates .env with a random password
set -a; source .env; set +a
docker compose up -d --wait moto warehouse

python local/simulate.py run              # five days of files, one run per day
python local/simulate.py verify           # compare with independently computed results

docker compose up -d --wait trino
python local/simulate.py query sql/athena/depot_performance.sql
```

`docker compose down --volumes` removes everything again.

## Example output

From a local run with the default synthetic data. The numbers describe generated data, not real
deliveries.

`simulate.py run` shows how late and corrected rows make a run rebuild earlier dates:

```text
2025-03-03: rebuilt 1 ship dates, 2025-03-03 to 2025-03-03
2025-03-04: rebuilt 3 ship dates, 2025-03-02 to 2025-03-04
2025-03-05: rebuilt 4 ship dates, 2025-03-02 to 2025-03-05
2025-03-06: rebuilt 5 ship dates, 2025-03-02 to 2025-03-06
2025-03-07: rebuilt 6 ship dates, 2025-03-02 to 2025-03-07
```

`simulate.py verify` compares the content of every table, not only the row counts:

```text
check                   expected rows  actual rows  result
processed shipments              1994         1994  ok
processed scans                  6923         6923  ok
rejected rows                      55           55  ok
delivery facts                   1994         1994  ok
daily depot totals                 93           93  ok
warehouse facts                  1994         1994  ok
```

The Athena report on depot performance, run on Trino:

```text
depot       region   shipments  delivered  on_time_pct  failed_attempts
Harbour     East     184        172        97.7         22
Central     Central  201        190        97.9         25
Northfield  North    210        202        98.0         20
Eastgate    East     199        195        98.5         15
Westbrook   West     208        199        98.5         23
Southport   South    202        193        99.0         14
```

## What was tested, and what was not

| AWS service | Local stand-in | Tested | Not tested |
|---|---|---|---|
| S3, Glue Data Catalog | [Moto](https://github.com/getmoto/moto) | Files, tables and partition changes through the real AWS SDK | Permissions |
| Glue jobs | PySpark 4.1, same code | All data logic | Startup and settings of the Glue service |
| Athena | [Trino](https://trino.io), which Athena is based on | Queries, results, partition filtering | Differences between Athena and Trino |
| Redshift | PostgreSQL | The load transaction and its results | `COPY`, permissions, the Data API |
| Step Functions | Moto | The definition is accepted, and all its paths are complete | A real execution, and the daily schedule |
| Terraform | Moto | All code is validated, and most resources are created and destroyed | Creating Redshift, the state machine and the schedule; deleting the saved Athena queries |

## Tests

```bash
pytest tests/test_unit.py                          # no services needed
pytest tests/test_pipeline.py                      # needs moto and warehouse
TRINO_TESTS=1 pytest tests/test_queries.py         # needs trino, after "simulate.py run"
bash scripts/check_terraform.sh                    # needs moto
```

The pipeline tests run the real jobs and check that:

- the lake and the warehouse match a second implementation in plain Python
  ([expected.py](src/parcel_lake/expected.py)), and repeating a day changes nothing;
- the result is the same when days are run in another order;
- after a crash at each publishing step, repeating the run gives the right result;
- a correction that empties a date removes its partition;
- too many bad rows, or a changed CSV header, stop the run before anything is published.

## Deploying to AWS

[docs/deploy_to_aws.md](docs/deploy_to_aws.md) has the steps, the estimated cost and how to remove
everything. AWS charges for these services.

## Project structure

```text
├── src/parcel_lake/
│   ├── config.py            rules, table definitions, job arguments
│   ├── process_job.py       Glue job 1: raw to processed
│   ├── curate_job.py        Glue job 2: processed to curated
│   ├── transforms.py        the data logic, independent of AWS
│   ├── lake.py              Spark reads and writes
│   ├── catalog.py           publishing through the Glue Data Catalog
│   ├── warehouse.py         Lambda function that loads Redshift
│   ├── redshift_schema.sql  warehouse tables and view
│   ├── generator.py         repeatable synthetic files with planted defects
│   └── expected.py          independent calculation of the correct results
├── glue/                    the scripts that Glue starts
├── sql/athena/              report queries
├── terraform/               all AWS resources
├── local/                   simulation and Trino settings
├── scripts/                 password setup, Terraform check, sample files
├── tests/                   unit, pipeline and query tests
└── docs/                    architecture, deployment, troubleshooting
```

## Documentation

- [Architecture and design decisions](docs/architecture.md)
- [Deploying to AWS](docs/deploy_to_aws.md)
- [Troubleshooting](docs/troubleshooting.md)

## Limitations

- Not run on AWS, as described above.
- The data is small: a few thousand rows. Nothing here says how it performs at scale.
- One run at a time.
- Rows older than 30 days are rejected.

## Possible improvements

- Apache Iceberg tables, which switch all partitions of a run at once
- Lake Formation permissions and masking for personal data
- Remote, encrypted Terraform state and separate environments
- Data quality trends and alerts before the limit is reached
