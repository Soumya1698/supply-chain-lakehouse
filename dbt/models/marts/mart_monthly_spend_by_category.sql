select
    trunc(o.order_date, 'MM') as order_month,
    p.category,
    count(o.po_id) as order_count,
    sum(o.quantity) as units_ordered,
    round(sum(o.quantity * o.unit_price), 2) as total_spend
from {{ ref('stg_purchase_orders') }} o
left join {{ ref('stg_products') }} p on o.product_id = p.product_id
where o.status != 'CANCELLED'
group by trunc(o.order_date, 'MM'), p.category
