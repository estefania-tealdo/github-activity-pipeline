{{
    config(materialized='incremental', unique_key='repo_date_type')
}}

with watermark as (
    {% if is_incremental() %}
        select max(event_date) as max_event_date from {{ this }}
    {% else %}
        select cast('1900-01-01' as timestamp) as max_event_date
    {% endif %}
),

events as (
    select e.*
    from {{ ref('stg_github_events') }} e
    cross join watermark w
    where e.event_date > w.max_event_date
),

aggregated as (
    select
        repo,
        event_date,
        event_type,
        repo || '_' || event_date::varchar || '_' || event_type as repo_date_type,
        count(*)                as event_count,
        count(distinct actor)   as unique_actors
    from events
    group by repo, event_date, event_type
)

select * from aggregated
