{{ config(severity='warn') }}
select order_id from {{ ref('fct_orders') }} where not amount_reconciles
