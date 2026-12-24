{{
    config(
        materialized='table',
        schema='gold',
        description='High-frequency caller-callee pairs. Used for fraud detection and interconnect analytics.'
    )
}}

/*
    mart_top_routes
    ────────────────
    Business use case: Revenue Assurance & Fraud Management.
    Subscribers with abnormally high call volumes to specific destinations
    are candidates for:
      - SIM box fraud (grey route termination)
      - Wangiri/missed-call fraud
      - IRSF (International Revenue Share Fraud)
*/

with route_daily as (
    select
        caller_msisdn,
        callee_msisdn,
        caller_operator,
        ingestion_date,

        count(*)                                                as total_attempts,
        count(case when call_status = 'CONNECTED' then 1 end)  as connected_count,
        count(case when call_status = 'DROPPED'   then 1 end)  as dropped_count,
        sum(duration_seconds)                                   as total_duration_seconds,
        avg(duration_seconds)                                   as avg_duration_seconds,
        min(call_start_ts)                                      as first_call_ts,
        max(call_start_ts)                                      as last_call_ts

    from {{ source('silver_cdr', 'cdr_silver') }}
    {% if var('processing_date', none) %}
    where ingestion_date = '{{ var("processing_date") }}'
    {% endif %}
    group by
        caller_msisdn,
        callee_msisdn,
        caller_operator,
        ingestion_date
),

with_stats as (
    select
        *,
        -- How many hours between first and last call on this route today?
        round(
            extract(epoch from (last_call_ts - first_call_ts)) / 3600.0,
            2
        )                                                       as active_hours,

        -- Calls per active hour (high = potential fraud)
        case
            when extract(epoch from (last_call_ts - first_call_ts)) = 0
            then total_attempts
            else round(
                total_attempts::numeric /
                nullif(extract(epoch from (last_call_ts - first_call_ts)) / 3600.0, 0),
                2
            )
        end                                                     as calls_per_hour

    from route_daily
    where total_attempts >= 3          -- ignore one-off contacts
),

fraud_scored as (
    select
        *,
        -- Wangiri signal: many short/zero-duration calls to same destination
        case
            when avg_duration_seconds < 5
             and total_attempts > 20    then 'WANGIRI_SUSPECT'
            -- High volume sustained calling
            when calls_per_hour > 30   then 'HIGH_VOLUME_SUSPECT'
            else 'NORMAL'
        end                                                     as fraud_flag,

        current_timestamp                                       as dbt_updated_at

    from with_stats
)

select * from fraud_scored
order by ingestion_date, total_attempts desc
