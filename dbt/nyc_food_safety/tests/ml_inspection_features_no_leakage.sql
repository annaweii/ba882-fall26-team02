-- Historical inspections must precede the target inspection.
-- Null values are allowed when no prior inspection exists.

select
    inspection_id,
    camis,
    inspection_date,
    days_since_last_inspection
from {{ ref('ml_inspection_features') }}
where days_since_last_inspection <= 0
