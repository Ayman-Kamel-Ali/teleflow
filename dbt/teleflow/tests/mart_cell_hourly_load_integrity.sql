select
    ingestion_date,
    cell_tower_id,
    call_hour
from {{ ref('mart_cell_hourly_load') }}
where total_attempts <> connected_calls + dropped_calls + busy_calls + no_answer_calls
   or drop_rate_pct < 0
   or drop_rate_pct > 100
   or drop_rate_pct <> round(
       dropped_calls::numeric / nullif(total_attempts, 0) * 100,
       2
   )
