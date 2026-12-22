-- 1:1 with raw.order_items: trim/cast/standardise, dedupe on order_item_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'order_items') }}
),

ranked as (
    select *, row_number() over (partition by order_item_id order by created_at desc nulls last, _loaded_at desc) as _rn
    from src
    where order_item_id is not null
)

select
    cast({{ clean_text('order_item_id') }} as varchar(64)) as order_item_id,
    cast({{ clean_text('order_id') }} as varchar(64)) as order_id,
    {{ clean_text('item_name') }} as item_name,
    lower({{ clean_text('item_category') }}) as item_category,
    cast(quantity as integer) as quantity,
    cast(unit_price as numeric(12,2)) as unit_price,
    cast(line_total as numeric(12,2)) as line_total,
    cast(created_at as timestamp) as created_at
from ranked
where _rn = 1
