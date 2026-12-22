-- 1:1 with raw.users: trim/cast/standardise, dedupe on user_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'users') }}
),

ranked as (
    select *, row_number() over (partition by user_id order by updated_at desc nulls last, _loaded_at desc) as _rn
    from src
    where user_id is not null
)

select
    cast({{ clean_text('user_id') }} as varchar(64)) as user_id,
    initcap({{ clean_text('full_name') }}) as full_name,
    lower({{ clean_text('email') }}) as email,
    {{ clean_phone('phone_number') }} as phone_number,
    initcap({{ clean_text('city') }}) as city,
    cast(signup_at as timestamp) as signup_at,
    lower({{ clean_text('account_status') }}) as account_status,
    cast(updated_at as timestamp) as updated_at,
    case when lower(trim(email)) ~ '^[^@ ]+@[^@ ]+[.][^@ ]+$' then true else false end as email_is_valid
from ranked
where _rn = 1
