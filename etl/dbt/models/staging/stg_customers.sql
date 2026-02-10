# dbt Staging Model - Customer Data Transformation

{{ config(
    materialized='incremental',
    unique_key='customer_id',
    on_schema_change='fail',
    indexes=[
        {'columns': ['customer_id'], 'type': 'hash'},
        {'columns': ['load_date'], 'type': 'hash'}
    ]
) }}

with source_data as (
    select
        customer_id,
        customer_name,
        email,
        phone,
        address,
        city,
        state,
        zip_code,
        country,
        created_date,
        updated_date,
        _loaded_at as load_date
    from {{ source('raw', 'customers') }}
    
    {% if execute %}
        {% if run_started_at is defined %}
            -- Incremental loading
            where load_date > (select max(load_date) from {{ this }})
        {% endif %}
    {% endif %}
),

-- Data quality checks
validated_data as (
    select
        source_data.*,
        -- Email validation
        case 
            when email like '%@%.%' then true 
            else false 
        end as has_valid_email,
        -- Phone validation
        case 
            when length(regexp_replace(phone, '[^0-9]', '')) >= 10 then true 
            else false 
        end as has_valid_phone,
        -- Address completeness
        case 
            when address is not null and city is not null and state is not null then true 
            else false 
        end as has_complete_address,
        current_timestamp() as dbt_loaded_at
    from source_data
    where customer_id is not null
),

-- Deduplicate in case of duplicates
deduplicated as (
    select
        *,
        row_number() over (partition by customer_id order by updated_date desc) as rn
    from validated_data
)

select
    *
from deduplicated
where rn = 1

{% if execute %}
    -- Log record count
    {{ log('Stg Customers: ' ~ execute_query | length ~ ' records loaded', info=true) }}
{% endif %}
