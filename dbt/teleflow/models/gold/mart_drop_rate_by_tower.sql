{{
    config(
        materialized='table',
        schema='gold',
        description='Daily drop rate and quality score per cell tower. SLA monitoring model.'
    )
}}

/*
    mart_drop_rate_by_tower
    ────────────────────────
    Business use case: Engineering / QoS SLA reporting.
    Surfaces towers breaching drop-rate thresholds so field teams
    can prioritise maintenance. Critical in Vodafone Egypt NOC reports.
*/

with daily_tower as (
    select
        cell_tower_id,
        city,
        ingestion_date,

        count(*)                                                        as total_calls,
        count(case when call_status = 'CONNECTED'   then 1 end)        as connected,
        count(case when call_status = 'DROPPED'     then 1 end)        as dropped,
        count(case when call_status = 'BUSY'        then 1 end)        as busy,
        count(case when call_status = 'NO_ANSWER'   then 1 end)        as no_answer,

        -- Voice-specific (drop rate is measured on voice calls only in 3GPP)
        count(case when call_type = 'VOICE' then 1 end)                as voice_attempts,
        count(case when call_type = 'VOICE'
                        and call_status = 'DROPPED' then 1 end)        as voice_dropped,
        count(case when call_type = 'VOICE'
                        and call_status = 'CONNECTED' then 1 end)      as voice_connected,

        avg(case when call_status = 'CONNECTED'
                 then duration_seconds end)                            as avg_duration_seconds,

        count(distinct caller_msisdn)                                  as unique_callers

    from {{ source('silver_cdr', 'cdr_silver') }}
    {% if var('processing_date', none) %}
    where ingestion_date = '{{ var("processing_date") }}'
    {% endif %}
    group by cell_tower_id, city, ingestion_date
),

with_rates as (
    select
        *,
        -- Overall drop rate
        round(dropped::numeric / nullif(total_calls, 0) * 100, 3)
                                                            as overall_drop_rate_pct,
        -- Voice-only drop rate (the telecom-standard KPI)
        round(voice_dropped::numeric / nullif(voice_attempts, 0) * 100, 3)
                                                            as voice_drop_rate_pct,
        -- Call Setup Success Rate (CSSR)
        round(connected::numeric / nullif(total_calls, 0) * 100, 3)
                                                            as cssr_pct

    from daily_tower
),

sla_flagged as (
    select
        *,
        -- SLA threshold: voice drop rate > 2% is a breach (industry standard)
        case
            when voice_drop_rate_pct > 2.0  then 'SLA_BREACH'
            when voice_drop_rate_pct > 1.0  then 'WARNING'
            else 'OK'
        end                                                 as sla_status,

        current_timestamp                                   as dbt_updated_at

    from with_rates
)

select * from sla_flagged
order by ingestion_date, voice_drop_rate_pct desc
