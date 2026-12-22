{{ config(severity='warn') }}
select order_id from {{ ref('stg_orders') }} where cancelled_at is not null and delivered_at is not null
