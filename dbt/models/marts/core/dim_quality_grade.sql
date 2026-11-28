select
    quality_grade as quality_grade_key,
    quality_grade,
    quality_grade_label_en,
    quality_grade_label_pt,
    description,
    sort_order,
    is_verifiable
from {{ ref('quality_grades') }}
