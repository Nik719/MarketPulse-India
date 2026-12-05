-- One row per news article (deduplicated on article_id), with the publication date in IST.
with source as (
    select * from {{ source('raw', 'news_events') }}
),

deduped as (
    select
        *,
        row_number() over (partition by article_id order by consumed_at desc, _loaded_at desc) as rn
    from source
)

select
    article_id,
    url,
    title,
    summary,
    source,
    published_at,
    published_at_estimated,
    cast({{ dbt.dateadd('minute', 330, 'published_at') }} as date) as news_date,
    produced_at,
    consumed_at,
    sentiment_score,
    sentiment_label,
    sentiment_model,
    n_companies,
    _loaded_at                                                    as loaded_at
from deduped
where rn = 1
