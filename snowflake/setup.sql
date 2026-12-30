-- Healthcare CDC pipeline: Snowflake setup
-- Flow: SQL Server CDC -> AWS DMS -> S3 -> Snowpipe -> Stream + Task -> dbt
-- Replace <bucket>, <role_arn>, <sns_arn> and <snowflake_user> with your own values.

-- 1. Database, schema, warehouse
USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS HEALTH;
CREATE SCHEMA IF NOT EXISTS HEALTH.RAW;
CREATE WAREHOUSE IF NOT EXISTS HEALTH_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;

-- 2. Storage integration (secure access to S3, no keys in code)
USE ROLE ACCOUNTADMIN;

CREATE STORAGE INTEGRATION IF NOT EXISTS s3_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = '<role_arn>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<bucket>/patients/', 's3://<bucket>/claims/');

GRANT USAGE ON INTEGRATION s3_int TO ROLE SYSADMIN;

-- Copy the IAM user ARN and external ID from here into the AWS role trust policy
DESC INTEGRATION s3_int;

-- 3. File format and stages
USE ROLE SYSADMIN;
USE SCHEMA HEALTH.RAW;

CREATE FILE FORMAT IF NOT EXISTS csv_ff
  TYPE = CSV
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"';

CREATE STAGE IF NOT EXISTS pat_stg
  URL = 's3://<bucket>/patients/'
  STORAGE_INTEGRATION = s3_int
  FILE_FORMAT = csv_ff;

CREATE STAGE IF NOT EXISTS clm_stg
  URL = 's3://<bucket>/claims/'
  STORAGE_INTEGRATION = s3_int
  FILE_FORMAT = csv_ff;

-- 4. Raw tables
CREATE TABLE IF NOT EXISTS patient_changes (
  op          VARCHAR(1),
  change_time TIMESTAMP_NTZ,
  patient_id  VARCHAR(36),
  first_name  VARCHAR,
  last_name   VARCHAR,
  gender      VARCHAR,
  birthdate   DATE,
  city        VARCHAR,
  state       VARCHAR,
  updated_at  TIMESTAMP_NTZ,
  file_name   VARCHAR,
  file_row    NUMBER,
  loaded_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS patients (
  patient_id VARCHAR(36),
  first_name VARCHAR,
  last_name  VARCHAR,
  gender     VARCHAR,
  birthdate  DATE,
  city       VARCHAR,
  state      VARCHAR,
  updated_at TIMESTAMP_NTZ,
  is_del     VARCHAR(1)
);

CREATE TABLE IF NOT EXISTS claims (
  claim_id      VARCHAR(36),
  patient_id    VARCHAR(36),
  provider_id   VARCHAR(36),
  insurance_id  VARCHAR(36),
  diagnosis1    VARCHAR,
  service_date  TIMESTAMP_NTZ,
  status1       VARCHAR,
  statusp       VARCHAR,
  outstanding1  NUMBER(12,2),
  outstanding_p NUMBER(12,2),
  file_name     VARCHAR,
  load_ts       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 5. Snowpipe (auto ingest through SNS)
-- Add the policy returned by this query to the SNS topic in AWS
SELECT SYSTEM$GET_AWS_SNS_IAM_POLICY('<sns_arn>');

CREATE OR REPLACE PIPE pat_pipe
  AUTO_INGEST = TRUE
  AWS_SNS_TOPIC = '<sns_arn>'
AS
COPY INTO patient_changes
  (op, change_time, patient_id, first_name, last_name,
   gender, birthdate, city, state, updated_at,
   file_name, file_row)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
         METADATA$FILENAME, METADATA$FILE_ROW_NUMBER
  FROM @pat_stg
)
FILE_FORMAT = (FORMAT_NAME = 'csv_ff');

CREATE OR REPLACE PIPE clm_pipe
  AUTO_INGEST = TRUE
  AWS_SNS_TOPIC = '<sns_arn>'
AS
COPY INTO claims
  (claim_id, patient_id, provider_id, insurance_id,
   diagnosis1, service_date, status1, statusp,
   outstanding1, outstanding_p, file_name)
FROM (
  SELECT $1, $2, $3, $4, $8, $19, $21, $23,
         $24, $26, METADATA$FILENAME
  FROM @clm_stg
);

-- Load files that were already in S3 before the pipes were created
ALTER PIPE pat_pipe REFRESH;
ALTER PIPE clm_pipe REFRESH;

-- 6. Stream and task (merge latest change into PATIENTS, soft delete)
CREATE OR REPLACE STREAM pat_strm
  ON TABLE patient_changes
  APPEND_ONLY = TRUE
  SHOW_INITIAL_ROWS = TRUE;

USE ROLE ACCOUNTADMIN;
GRANT EXECUTE TASK ON ACCOUNT TO ROLE SYSADMIN;

USE ROLE SYSADMIN;

CREATE OR REPLACE TASK HEALTH.RAW.PAT_TASK
  WAREHOUSE = HEALTH_WH
  SCHEDULE = '5 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('HEALTH.RAW.PAT_STRM')
AS
MERGE INTO HEALTH.RAW.PATIENTS t
USING (
  SELECT * FROM HEALTH.RAW.PAT_STRM
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY patient_id
    ORDER BY change_time DESC, file_name DESC, file_row DESC
  ) = 1
) s
ON t.patient_id = s.patient_id
WHEN MATCHED THEN UPDATE SET
  t.first_name = s.first_name,
  t.last_name  = s.last_name,
  t.gender     = s.gender,
  t.birthdate  = s.birthdate,
  t.city       = s.city,
  t.state      = s.state,
  t.updated_at = IFF(s.op = 'D', s.change_time::TIMESTAMP_NTZ, s.updated_at::TIMESTAMP_NTZ),
  t.is_del     = IFF(s.op = 'D', 'Y', 'N')
WHEN NOT MATCHED THEN INSERT
  (patient_id, first_name, last_name, gender, birthdate, city, state, updated_at, is_del)
VALUES
  (s.patient_id, s.first_name, s.last_name, s.gender, s.birthdate, s.city, s.state,
   IFF(s.op = 'D', s.change_time::TIMESTAMP_NTZ, s.updated_at::TIMESTAMP_NTZ),
   IFF(s.op = 'D', 'Y', 'N'));

ALTER TASK HEALTH.RAW.PAT_TASK RESUME;
-- To stop it and save credits: ALTER TASK HEALTH.RAW.PAT_TASK SUSPEND;

-- 7. Role for dbt (least privilege)
USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS TRANSFORMER;
GRANT USAGE ON WAREHOUSE HEALTH_WH TO ROLE TRANSFORMER;
GRANT USAGE, CREATE SCHEMA ON DATABASE HEALTH TO ROLE TRANSFORMER;
GRANT USAGE ON SCHEMA HEALTH.RAW TO ROLE TRANSFORMER;
GRANT SELECT ON ALL TABLES IN SCHEMA HEALTH.RAW TO ROLE TRANSFORMER;
GRANT SELECT ON FUTURE TABLES IN SCHEMA HEALTH.RAW TO ROLE TRANSFORMER;
GRANT ROLE TRANSFORMER TO ROLE SYSADMIN;
GRANT ROLE TRANSFORMER TO USER <snowflake_user>;