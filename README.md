# Healthcare CDC Pipeline: SQL Server to Snowflake with dbt

Changes made in SQL Server flow automatically to Snowflake, and dbt builds analytics models with full patient history.
Data: synthetic healthcare data from [Synthea](https://synthea.mitre.org/).

## Architecture

```
patients: SQL Server (EC2, CDC) -> AWS DMS -> S3 -> SNS -> Snowpipe
          -> RAW.PATIENT_CHANGES -> Stream + Task (MERGE) -> RAW.PATIENTS

claims:   CSV file -> S3 -> SNS -> Snowpipe -> RAW.CLAIMS

RAW -> dbt (staging -> marts)
```

## Tech stack
SQL Server, AWS (EC2, DMS, S3, SNS, IAM), Snowflake (Snowpipe, Streams, Tasks), dbt, Git

## What is inside
- `snowflake/setup.sql`: integration, stages, tables, pipes, stream, task, dbt role
- `models/staging/`: `stg_patients`, `stg_patient_changes`, `stg_claims` (views)
- `models/marts/dim_patient.sql`: SCD Type 2 from every CDC change, using `LEAD()`
- `models/marts/fct_claims.sql`: incremental model with `merge` on `claim_id`
- `snapshots/pat_snap.yml`: SCD Type 2 with a dbt snapshot
- `macros/cur_flag.sql`: current row flag
- `tests/no_neg_claim.sql`: fails if an outstanding amount is negative

## Design decisions
- **Soft delete:** deleted patients are kept with `is_del = 'Y'`.
- **Append-only landing table:** `PATIENT_CHANGES` keeps every insert, update and delete.
- **Latest change wins:** ordered by change time, file name and file row number.
- **Why two history methods:** a snapshot only sees values at run time. `dim_patient` reads the change log, so changes between runs are not lost.
- **No keys in code:** Snowflake reads S3 through a storage integration (IAM role).

## Run it
1. Run `snowflake/setup.sql` after replacing the `<...>` placeholders, and finish the AWS IAM, SNS and S3 event setup.
2. Add a `health_dbt` profile in `~/.dbt/profiles.yml`.
3. Run `dbt build`.

## Results
- 11,572 claims loaded, all with a unique `claim_id`
- End-to-end test passed: a city update in SQL Server reached `dim_patient` as a new history row

## Next steps
Airflow orchestration and CI/CD.