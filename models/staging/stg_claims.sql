select
    claim_id,
    patient_id,
    provider_id,
    insurance_id,
    diagnosis1,
    service_date,
    upper(trim(status1)) as status1,
    upper(trim(statusp)) as statusp,
    coalesce(outstanding1, 0) as outstanding1,
    coalesce(outstanding_p, 0) as outstanding_p,
    file_name,
    load_ts
from {{ source('raw', 'claims') }}