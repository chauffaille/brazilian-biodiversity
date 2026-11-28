{#- Fails for rows whose latitude/longitude are outside the valid range, or (optionally) far
    outside a bounding box such as Brazil's. NULL coordinates pass. -#}
{% test coordinates_in_range(model, latitude_column, longitude_column,
                             min_lat=-90, max_lat=90, min_lon=-180, max_lon=180) %}
select *
from {{ model }}
where ({{ latitude_column }} is not null and {{ latitude_column }} not between {{ min_lat }} and {{ max_lat }})
   or ({{ longitude_column }} is not null and {{ longitude_column }} not between {{ min_lon }} and {{ max_lon }})
   or (({{ latitude_column }} is null) <> ({{ longitude_column }} is null))
{% endtest %}
