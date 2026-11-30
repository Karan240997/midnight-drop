{{ config(materialized='incremental', incremental_strategy='merge', unique_key='event_id') }}

with bounded as (
    select * from {{ source('raw', 'arrivals') }}
    where arrival_seq <= {{ var('through_seq') }}
),
changed_keys as (
    select distinct event_id from bounded
    {% if is_incremental() %}
    where arrival_seq > {{ var('after_seq') }}
    {% endif %}
),
first_seen as (
    select b.* from bounded b
    join changed_keys k using (event_id)
    qualify row_number() over (partition by b.event_id order by b.arrival_seq) = 1
)
select event_id, order_id, kind, cents, effective_at, arrival_seq as first_arrival_seq
from first_seen
