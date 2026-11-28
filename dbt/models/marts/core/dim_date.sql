{{ config(indexes=[{'columns': ['date_key'], 'unique': True}]) }}
-- Generated calendar. Observation dates can be decades old, so the spine starts at
-- var('dim_date_start') and ends var('dim_date_end_years_ahead') years after today.
with spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('" ~ var('dim_date_start') ~ "' as date)",
        end_date="(current_date + interval '" ~ var('dim_date_end_years_ahead') ~ " year')::date"
    ) }}
)
select
    to_char(date_day, 'YYYYMMDD')::int                as date_key,
    date_day::date                                    as date,
    extract(year from date_day)::int                  as year,
    extract(quarter from date_day)::int               as quarter,
    extract(month from date_day)::int                 as month,
    to_char(date_day, 'YYYY-MM')                      as year_month,
    extract(day from date_day)::int                   as day_of_month,
    extract(isodow from date_day)::int                as iso_day_of_week,
    extract(week from date_day)::int                  as iso_week,
    extract(isodow from date_day) in (6, 7)           as is_weekend,
    -- southern-hemisphere meteorological seasons (Brazil)
    case
        when extract(month from date_day) in (12, 1, 2) then 'summer'
        when extract(month from date_day) in (3, 4, 5)  then 'autumn'
        when extract(month from date_day) in (6, 7, 8)  then 'winter'
        else 'spring'
    end                                               as season_br
from spine
