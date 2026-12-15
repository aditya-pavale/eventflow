select date_trunc('hour', window_start) as hour,
       wiki,
       sum(events)      as events,
       sum(bot_events)  as bot_events,
       round(sum(bot_events)::numeric / nullif(sum(events), 0), 3) as bot_share,
       sum(bytes_delta) as bytes_delta
from {{ source('raw', 'wiki_window_counts') }}
group by 1, 2
