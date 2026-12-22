select po_id, supplier_id, product_id, order_date, quantity, unit_price, status
from {{ source('silver', 'purchase_orders') }}
