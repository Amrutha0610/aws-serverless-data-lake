# Troubleshooting

## Local simulation

| Symptom | Fix |
|---|---|
| `Run scripts/init_env.sh first` or `KeyError: 'WAREHOUSE_PASSWORD'` | Run `bash scripts/init_env.sh`, then `set -a; source .env; set +a`. |
| `The local lake already exists` | Start again with `docker compose down --volumes`. This deletes the local data. |
| `Table 'lake.parcel_lake...' does not exist` | The simulator keeps everything in memory. After it restarts, run `simulate.py run` again. |
| `password authentication failed` | The database keeps its first password. Restore the old `.env`, or use `docker compose down --volumes`. |
| Port 5000, 8080 or 5433 is already in use | Stop the other program. The warehouse port can be changed in `.env`. |
| Spark or Trino stops without a message | Not enough memory. Run `docker compose stop trino` while Spark is running. |
| The first run takes many minutes | Spark downloads its S3 libraries, about 630 MB, once. |

## Runs on AWS

| Symptom | What to check |
|---|---|
| `DataQualityError` | Query `rejected_rows` for that arrival date. Fix the files, then start the run again. |
| `CSV header does not conform to the schema` | The sender changed the columns. Nothing was published. |
| `No manifest for ...` | The process job has not succeeded for that date yet. |
| `ConcurrentRunsExceededException` | Another run is active. Wait for it to finish. |
| `AccessDenied` | The role in the message, in `terraform/`. |

## Repeating a run

Every step can be repeated for any arrival date, in any order. To rebuild everything from the raw
files, run each arrival date again.
