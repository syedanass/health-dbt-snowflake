with src as (
    select * from {{ source('raw', 'patients') }}
)

select
    patient_id,
    trim(first_name) as first_name,
    trim(last_name) as last_name,
    upper(gender) as gender,
    birthdate,
    city,
    state,
    updated_at,
    is_del
from src