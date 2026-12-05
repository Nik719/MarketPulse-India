select article_id, sentiment_score
from {{ ref('stg_news_events') }}
where sentiment_score < -1 or sentiment_score > 1
