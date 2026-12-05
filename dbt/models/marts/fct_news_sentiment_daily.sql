-- Daily headline count and average sentiment per company (news date in IST).
-- Only high-confidence mentions feed the count and the average; low-confidence mentions are
-- counted separately in low_confidence_count and never mixed in silently.
with mentions as (
    select
        e.news_date,
        m.company_id,
        m.confidence,
        e.sentiment_score,
        e.sentiment_label
    from {{ ref('stg_news_mentions') }} as m
    inner join {{ ref('stg_news_events') }} as e on m.article_id = e.article_id
),

daily as (
    select
        news_date,
        company_id,
        sum(case when confidence = 'high' then 1 else 0 end)                                 as headline_count,
        avg(case when confidence = 'high' then sentiment_score end)                          as avg_sentiment,
        sum(case when confidence = 'high' and sentiment_label = 'positive' then 1 else 0 end) as positive_count,
        sum(case when confidence = 'high' and sentiment_label = 'negative' then 1 else 0 end) as negative_count,
        sum(case when confidence = 'high' and sentiment_label = 'neutral' then 1 else 0 end)  as neutral_count,
        sum(case when confidence = 'low' then 1 else 0 end)                                  as low_confidence_count
    from mentions
    group by news_date, company_id
),

companies as (
    select company_key, company_id, symbol, valid_from, valid_to from {{ ref('dim_company') }}
)

select
    {{ date_key('d.news_date') }} as date_key,
    c.company_key,
    d.company_id,
    c.symbol,
    d.news_date,
    d.headline_count,
    d.avg_sentiment,
    d.positive_count,
    d.negative_count,
    d.neutral_count,
    d.low_confidence_count
from daily as d
inner join companies as c
    on d.company_id = c.company_id
   and d.news_date >= c.valid_from
   and d.news_date < c.valid_to
