-- One row per article and company mention. confidence = 'high' (symbol, full name, alias) or
-- 'low' (ambiguous symbol/word such as BSE or Eternal): low matches are kept but flagged.
with source as (
    select * from {{ source('raw', 'news_company_mentions') }}
),

deduped as (
    select
        *,
        row_number() over (partition by mention_id order by _loaded_at desc) as rn
    from source
)

select
    mention_id,
    article_id,
    symbol as company_id,
    matched_alias,
    match_type,
    confidence
from deduped
where rn = 1
