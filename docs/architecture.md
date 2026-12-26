# Architecture

```mermaid
flowchart TB
    F[Daily files] --> R[(raw)]
    subgraph S3 bucket
        R
        Q[(quarantine)]
        P[(processed)]
        C[(curated)]
    end
    R --> J1[Glue job: process]
    J1 -. unusable rows .-> Q
    J1 --> P
    P --> J2[Glue job: curate]
    J2 --> C
    J1 & J2 -. switch partitions .-> K[Glue Data Catalog]
    K --> A[Athena]
    C --> A
    C --> L[Lambda: load] --> W[(Redshift Serverless)]
    SF[Step Functions] -.-> J1 & J2 & L
    SF -. failure .-> N[SNS alert]
```

## Data

| Table | One row per | Partition |
|---|---|---|
| `processed.shipments` | Shipment, latest version | `ship_date` |
| `processed.scans` | Tracking scan, latest version | `event_date` |
| `curated.fact_delivery` | Shipment with its delivery outcome | `ship_date` |
| `curated.depot_daily` | Ship date, depot and route | `ship_date` |
| `curated.dim_depot` | Depot | None |
| `quarantine.rejected_rows` | Unusable row, with reasons and original content | `ingest_date` |

The names before the dot are S3 folders. In the catalog, all tables are in one database.

## Design decisions

### Files are never changed in place
Plain Parquet folders have no transactions. A job that overwrites a partition leaves it empty or
half-written if it fails, and a query that runs at that moment reads the wrong data.

Here each attempt writes to its own folder, such as `run=<id>/ship_date=2025-03-03/`. Only when the
files are complete is the partition's catalog entry pointed at the new folder. Each partition
switches in one step. A run that changes several partitions switches them one after another, so a
query that spans dates can briefly see new and old partitions together.

Files that no partition uses any more are deleted after seven days, which also leaves time to
investigate or go back.

Apache Iceberg solves the same problem, and switches all partitions at once. It is the better choice
for a larger lake. Doing it by hand here keeps the mechanism visible and the files readable by any
tool.

### Late and corrected rows
Each row has a version, and the highest version wins. For equal versions, the first arrival wins, so
a file sent twice changes nothing.

A correction can also change a row's date. The row must then appear under the new date and disappear
from the old one. The process job therefore rebuilds every date that holds any version of a
delivered row.

### The manifest is written before anything is published
The first job records which ship dates are affected, and the later steps rebuild exactly those.

Suppose a row moves from 3 March to 2 March, and the run crashes after the processed table has been
updated. On the next attempt, nothing in the processed data shows that the row was ever on 3 March,
so the curated table would keep a stale copy. Because the manifest already names both dates, and
repeated runs only add to it, the next attempt cleans up both. The tests crash the run at every
publishing step.

### Validation in two levels
- **Rows:** a row that breaks a rule goes to `rejected_rows` with every reason and its original
  content. The other rows continue.
- **Files:** if more than 10% of the rows are rejected, or a CSV header has changed, the run stops
  before publishing. Yesterday's data stays available.

### Partitions are registered by the jobs, not by a crawler
The jobs know what they wrote, so a crawler would add cost, delay and guesswork about types.

### Loading Redshift
The affected dates are deleted and inserted again in one transaction. `MERGE` would not be enough,
because it cannot remove a row from a date that it moved away from.

One `COPY` with a manifest names the exact files, so the load cannot pick up files of an older run.
The Redshift Data API limits the number of statements in a transaction, which is another reason to
use one `COPY` rather than one per date.

### Permissions
Each part has its own role. The Glue role can write to every zone except raw, so a bug in a job
cannot damage the source files. Redshift can read only the curated zone and the manifests.

## Limits of this design

- **One run at a time.** Two runs at once could overwrite each other's catalog changes. The Glue
  jobs allow only one concurrent run, but nothing stops two different workflow executions from
  taking turns. A larger system needs a lock or a table format with transactions.
- **Rows older than 30 days** are rejected. A correction that moves a row by more than 30 days may
  not find its earlier version.
- **No personal data rules.** Real parcel data contains names and addresses, which would need
  masking and access control, for example with Lake Formation.
