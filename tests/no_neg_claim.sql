select
    claim_id,
    outstanding1,
    outstanding_p
from {{ ref('fct_claims') }}
where outstanding1 < 0
   or outstanding_p < 0