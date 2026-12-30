{{ config(
    materialized='incremental',
    unique_key='claim_id',
    incremental_strategy='merge'
) }}

select
    claim_id, patient_id, provider_id, insurance_id,
    diagnosis1, service_date, status1, statusp,
    outstanding1, outstanding_p, file_name, load_ts
from {{ ref('stg_claims') }}

{% if is_incremental() %}
where load_ts >= (select max(load_ts) from {{ this }})
{% endif %}

qualify row_number() over (
    partition by claim_id
    order by load_ts desc, file_name desc
) = 1