{{
    config(
        materialized='table',
        schema='gold',
        description='Hourly call volume and quality metrics per cell tower. Network planning KPI.'
    )
}}

/*
    mart_cell_hourly_load
    ──────────────────────
    Business use case: Network Operations Center (NOC) monitoring.
    Identifies overloaded towers and peak congestion windows.
    This is a core NOC dashboard table at any telco.
*/

with all_events as (
    select
        cell_tower_id,
        city,
        call_hour,
        ingestion_date,
        call_type,
        call_status,
        duration_seconds,
        roaming_flag
    from {{ source('silver_cdr', 'cdr_silver') }}
    {% if var('processing_date', none) %}
    where ingestion_date = '{{ var("processing_date") }}'
    {% endif %}
),

hourly as (
    select
        cell_tower_id,
        city,
        ingestion_date,
        call_hour,

        -- Volume
        count(*)                                                    as total_attempts,
        count(case when call_status = 'CONNECTED'  then 1 end)     as connected_calls,
        count(case when call_status = 'DROPPED'    then 1 end)     as dropped_calls,
        count(case when call_status = 'BUSY'       then 1 end)     as busy_calls,
        count(case when call_status = 'NO_ANSWER'  then 1 end)     as no_answer_calls,

        -- Type breakdown
        count(case when call_type = 'VOICE' then 1 end)            as voice_attempts,
        count(case when call_type = 'SMS'   then 1 end)            as sms_attempts,
        count(case when call_type = 'DATA'  then 1 end)            as data_attempts,

        -- Traffic volume (Erlangs proxy = total connected seconds)
        coalesce(sum(case when call_status = 'CONNECTED'
                     then duration_seconds end), 0)                as total_connected_seconds,

        -- Roaming traffic
        sum(roaming_flag)                                          as roaming_calls

    from all_events
    group by
        cell_tower_id,
        city,
        ingestion_date,
        call_hour
),

with_kpis as (
    select
        *,
        -- Drop Rate % — key QoS SLA metric
        round(dropped_calls::numeric / nullif(total_attempts, 0) * 100, 2)
                                                                    as drop_rate_pct,

        -- Call Success Rate %
        round(connected_calls::numeric / nullif(total_attempts, 0) * 100, 2)
                                                                    as call_success_rate_pct,

        -- Traffic intensity (simplified Erlang B proxy)
        round(total_connected_seconds / 3600.0, 4)                 as traffic_erlangs,

        current_timestamp                                           as dbt_updated_at
    from hourly
)

select * from with_kpis
order by ingestion_date, cell_tower_id, call_hour
