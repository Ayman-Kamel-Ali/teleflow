{{
    config(
        materialized='table',
        schema='gold',
        description='Daily per-subscriber usage KPIs. One row per (caller_msisdn, ingestion_date).'
    )
}}

/*
    mart_user_daily_usage
    ─────────────────────
    Business use case: Customer analytics, churn scoring, ARPU calculation.
    Aggregates all CDR events for each subscriber per day.
*/

with base as (
    select *
    from {{ source('silver_cdr', 'cdr_silver') }}
    where call_status = 'CONNECTED'        -- only billable events
    {% if var('processing_date', none) %}
    and ingestion_date = '{{ var("processing_date") }}'
    {% endif %}
),

aggregated as (
    select
        caller_msisdn,
        caller_operator,
        ingestion_date,

        -- Volume metrics
        count(*)                                                    as total_events,
        count(case when call_type = 'VOICE' then 1 end)            as voice_calls,
        count(case when call_type = 'SMS'   then 1 end)            as sms_count,
        count(case when call_type = 'DATA'  then 1 end)            as data_sessions,

        -- Duration metrics (voice & data)
        coalesce(sum(case when call_type = 'VOICE'
                     then duration_seconds end), 0)                as total_voice_seconds,
        coalesce(sum(case when call_type = 'DATA'
                     then duration_seconds end), 0)                as total_data_seconds,
        coalesce(avg(case when call_type = 'VOICE'
                     then duration_seconds end), 0)                as avg_voice_duration_seconds,

        -- Roaming
        sum(roaming_flag)                                          as roaming_events,

        -- Distinct destinations
        count(distinct callee_msisdn)                              as unique_contacts,

        -- Peak hour (mode of call_hour for this subscriber/day)
        mode() within group (order by call_hour)                   as peak_call_hour

    from base
    group by
        caller_msisdn,
        caller_operator,
        ingestion_date
),

final as (
    select
        *,
        round(total_voice_seconds / 60.0, 2)  as total_voice_minutes,
        case
            when voice_calls = 0 then 0
            else round(total_voice_seconds::numeric / voice_calls, 1)
        end                                    as avg_voice_duration_minutes,
        current_timestamp                      as dbt_updated_at
    from aggregated
)

select * from final
