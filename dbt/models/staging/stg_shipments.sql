select shipment_id, po_id, carrier, ship_date, delivery_date, delivered_qty
from {{ source('silver', 'shipments') }}
