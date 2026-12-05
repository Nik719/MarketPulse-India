{{ config(severity='warn') }}
-- Stream health: the consumer should write an article within 10 minutes of the producer
-- publishing it. Warns (does not fail the build) when it was slower.
select article_id, produced_at, consumed_at
from {{ source('raw', 'news_events') }}
where {{ dbt.datediff('produced_at', 'consumed_at', 'second') }} > 600
