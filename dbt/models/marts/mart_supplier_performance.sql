with orders as (
    select * from {{ ref('stg_purchase_orders') }}
    where status != 'CANCELLED'
),

joined as (
    select
        o.po_id,
        o.supplier_id,
        s.supplier_name,
        s.country,
        o.quantity * o.unit_price as order_value,
        d.delivery_date,
        datediff(d.delivery_date, o.order_date) as days_to_deliver,
        case
            when d.delivery_date is null then null
            else cast(datediff(d.delivery_date, o.order_date) <= s.lead_time_days as int)
        end as on_time
    from orders o
    left join {{ ref('stg_shipments') }} d on o.po_id = d.po_id
    left join {{ ref('stg_suppliers') }} s on o.supplier_id = s.supplier_id
)

select
    supplier_id,
    supplier_name,
    country,
    count(po_id) as total_orders,
    round(sum(order_value), 2) as total_order_value,
    count(delivery_date) as delivered_orders,
    round(avg(days_to_deliver), 1) as avg_days_to_deliver,
    round(avg(on_time), 3) as on_time_rate
from joined
group by supplier_id, supplier_name, country
