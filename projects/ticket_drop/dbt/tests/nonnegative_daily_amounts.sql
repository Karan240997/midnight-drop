select * from {{ ref('daily_revenue') }}
where gross_cents < 0 or refund_cents < 0 or net_cents != gross_cents - refund_cents
