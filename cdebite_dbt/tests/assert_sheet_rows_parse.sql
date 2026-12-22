{{ config(severity='warn') }}
select 'promos' as src, campaign_promo_id as id from {{ ref('stg_marketing_campaigns_promos') }} where has_parse_error
union all select 'refunds', ticket_id from {{ ref('stg_support_refunds_disputes') }} where has_parse_error
union all select 'shifts', shift_id from {{ ref('stg_courier_shifts_incentives') }} where has_parse_error
union all select 'contracts', contract_id from {{ ref('stg_restaurant_commission_contracts') }} where has_parse_error
