# dbt Data Mart Model - Customer Metrics

{{ config(
    materialized='table',
    schema='data_marts',
    tags=['daily', 'marts'],
    meta={'owner': 'analytics', 'sla': '4 hours'}
) }}

with customer_base as (
    select
        customer_id,
        customer_name,
        email,
        phone,
        address,
        city,
        state,
        country,
        created_date,
        updated_date
    from {{ ref('stg_customers') }}
),

-- Join with order data for metrics
orders as (
    select
        customer_id,
        count(*) as total_orders,
        sum(order_amount) as total_spend,
        max(order_date) as last_order_date,
        min(order_date) as first_order_date,
        avg(order_amount) as avg_order_value
    from {{ source('raw', 'orders') }}
    group by customer_id
),

-- Calculate customer segments
customer_metrics as (
    select
        c.customer_id,
        c.customer_name,
        c.email,
        c.phone,
        c.city,
        c.state,
        c.country,
        coalesce(o.total_orders, 0) as lifetime_orders,
        coalesce(o.total_spend, 0) as lifetime_value,
        coalesce(o.last_order_date, c.created_date) as last_order_date,
        c.created_date,
        c.updated_date,
        -- Customer segmentation
        case
            when coalesce(o.total_spend, 0) >= 10000 then 'VIP'
            when coalesce(o.total_spend, 0) >= 1000 then 'Premium'
            when coalesce(o.total_spend, 0) >= 100 then 'Regular'
            else 'New'
        end as customer_segment,
        -- Churn risk (no order in 90 days)
        case
            when coalesce(datediff(day, o.last_order_date, current_date()), 999) > 90 then true
            else false
        end as churn_risk,
        current_timestamp() as dbt_loaded_at
    from customer_base c
    left join orders o on c.customer_id = o.customer_id
)

select * from customer_metrics
