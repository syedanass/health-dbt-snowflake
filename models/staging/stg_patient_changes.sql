select
    coalesce(nullif(trim(op), ''), 'I') as op,
    change_time,
    patient_id,
    trim(first_name) as first_name,
    trim(last_name) as last_name,
    upper(gender) as gender,
    birthdate,
    city,
    state,
    file_name,
    file_row
from {{ source('raw', 'patient_changes') }}