{{ config(materialized='table') }}

with restaurants as (
    select *
    from {{ ref('mart_restaurant_risk') }}
),

citation_counts as (
    select
        r.camis,
        v.violation_code,
        count(distinct v.inspection_id) as inspections_with_code
    from restaurants as r
    join {{ ref('fct_violations') }} as v
        on r.camis = v.camis
    where v.is_critical is true
      and v.inspection_id is not null
      and v.inspection_date >= date_sub(r.as_of_date, interval 12 month)
      and v.inspection_date < r.as_of_date
    group by r.camis, v.violation_code
),

highlights as (
    select
        c.camis,
        string_agg(
            format(
                '%s (%s): %d %s',
                coalesce(l.reviewed_label, 'Critical citation'),
                c.violation_code,
                c.inspections_with_code,
                if(c.inspections_with_code = 1, 'inspection', 'inspections')
            ),
            '; ' order by c.inspections_with_code desc, c.violation_code
            limit 3
        ) as citation_highlights_12m
    from citation_counts as c
    left join {{ ref('violation_labels_reviewed') }} as l
        on c.violation_code = l.violation_code
    group by c.camis
)

select
    r.camis,
    r.restaurant_name,
    r.as_of_date,
    r.last_inspection_date,
    r.last_inspection_score,
    r.inspection_count_12m,
    r.critical_violation_count_12m,
    r.zip_food_complaint_count_90d,
    case
        when r.inspection_count_12m = 0
            then 'No inspections recorded in the prior 12 months.'
        when h.citation_highlights_12m is null
            then 'No critical citations found in the available records for this window.'
        else h.citation_highlights_12m
    end as citation_highlights_12m
from restaurants as r
left join highlights as h
    on r.camis = h.camis
