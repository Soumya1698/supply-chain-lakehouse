select supplier_id, supplier_name, country, lead_time_days, rating
from {{ source('silver', 'suppliers') }}
