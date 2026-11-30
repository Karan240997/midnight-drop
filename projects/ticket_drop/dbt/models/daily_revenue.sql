{{ config(materialized='view') }}
select cast(effective_at as date) as effective_date_utc,
       sum(case when kind = 'sale' then cents else 0 end) as gross_cents,
       sum(case when kind = 'refund' then cents else 0 end) as refund_cents,
       sum(case when kind = 'sale' then cents else -cents end) as net_cents,
       count(*) as event_count
from {{ ref('canonical_events') }}
group by 1
