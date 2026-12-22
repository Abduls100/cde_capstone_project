{{ config(severity='warn') }}
select order_id from {{ ref('fct_orders') }} where is_delivered and not has_contract
