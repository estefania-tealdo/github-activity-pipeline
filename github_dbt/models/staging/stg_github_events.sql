with source as (
    select * from main.raw_github_events
),

renamed as (
    select
        event_id,
        event_type,
        repo,
        actor,
        action,
        created_at::timestamp   as created_at,
        fetched_at::timestamp   as fetched_at,
        date_trunc('day', created_at::timestamp) as event_date
    from source
)

select * from renamed
