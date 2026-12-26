-- dim_remote: two real members (true/false) plus a labelled unknown member.
--
-- The natural key is the boolean rendered as 'true'/'false'; the unknown member has a NULL
-- remote_value and is_unknown = true, so it is never confused with a real member.
with remote_values as (
    select cast(true  as boolean) as remote_value
    union all
    select cast(false as boolean)
),

with_unknown as (
    select remote_value from remote_values
    union all
    select cast(null as boolean)
)

select
    lower(to_hex(md5(to_utf8(coalesce(cast(remote_value as varchar), 'unknown'))))) as remote_key,
    remote_value,
    case
        when remote_value is null then 'Unknown'
        when remote_value         then 'Remote'
        else                           'On-site'
    end                                                                           as remote_label,
    remote_value is null                                                          as is_unknown
from with_unknown
