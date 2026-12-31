with bounds as (
  select min(payment_date) as first_date, max(payment_date) as last_date
  from {{ ref('stg_payments') }}
),

dates as (
  select explode(sequence(first_date, last_date, interval 1 day)) as date_day
  from bounds
  where first_date is not null
)

select
  date_day,
  year(date_day) as year,
  quarter(date_day) as quarter,
  month(date_day) as month,
  day(date_day) as day_of_month,
  date_format(date_day, 'EEEE') as day_name,
  dayofweek(date_day) in (1, 7) as is_weekend
from dates
