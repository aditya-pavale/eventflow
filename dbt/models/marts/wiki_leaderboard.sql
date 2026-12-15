select wiki,
       sum(events)     as events,
       sum(bot_events) as bot_events,
       rank() over (order by sum(events) desc) as rnk
from {{ source('raw', 'wiki_window_counts') }}
group by wiki
