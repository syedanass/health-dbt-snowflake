{{ config(materialized='table') }}

with hist as (
    select
        patient_id, first_name, last_name, gender,
        birthdate, city, state, op,
        change_time as valid_from,
        lead(change_time) over (
            partition by patient_id
            order by change_time, file_name, file_row
        ) as valid_to
    from {{ ref('stg_patient_changes') }}
)

select
    patient_id, first_name, last_name, gender,
    birthdate, city, state,
    valid_from,
    valid_to,
    case when valid_to is null then 'Y' else 'N' end as is_cur,
    case when op = 'D' then 'Y' else 'N' end as is_del
from hist