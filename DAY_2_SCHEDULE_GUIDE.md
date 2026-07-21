# Day 2: Scheduling + Catchup (Backfill) Guide

This guide gives practical schedule examples for Airflow and explains catchup behavior with code from `dags/day2_schedule_options.py`.

## 1. What `catchup` Means

- `catchup=False`: Airflow does not create historical runs from `start_date` up to now. It schedules only the latest interval(s).
- `catchup=True`: Airflow creates historical interval runs (backfill behavior) from `start_date` to now.

## 2. Included DAG Examples

All examples are in `dags/day2_schedule_options.py`.

### Daily

- `day2_daily_no_catchup_api`
  - `schedule="@daily"`
  - `catchup=False`
  - One API call example using JSONPlaceholder

- `day2_daily_with_catchup_api`
  - `schedule="@daily"`
  - `catchup=True`
  - Logs `logical_date` per historical run

### Hourly

- `day2_hourly_no_catchup_api`
  - `schedule="@hourly"`
  - `catchup=False`
  - Fetches current weather snapshot from Open-Meteo

- `day2_hourly_with_catchup_api`
  - `schedule="@hourly"`
  - `catchup=True`
  - Logs `logical_date` for each backfill run

### Monthly

- `day2_monthly_no_catchup_api`
  - `schedule="0 6 1 * *"` (at 06:00 UTC on day 1 of month)
  - `catchup=False`

- `day2_monthly_with_catchup_api`
  - `schedule="0 6 1 * *"`
  - `catchup=True`
  - Uses `data_interval_end` in task context

### Monthly Backfill Logic Change Demo (45 Days)

- `day2_monthly_backfill_45d_logic_demo`
  - `schedule="0 7 1 * *"`
  - `catchup=True`
  - Calls Open-Meteo Archive API with two approaches:
    1. **Naive (wrong for backfill):** window uses runtime today (`datetime.utcnow()`)
    2. **Correct:** window uses `data_interval_end` for each historical run

## 3. Why Backfill + Today-Based Logic Can Be Wrong

If you backfill 6 months and task code uses runtime today:

- Every run fetches the same latest 45 days
- Historical runs no longer represent their own schedule interval

Correct approach:

- Base fetch window on `data_interval_start` or `data_interval_end`
- Then each historical run fetches the intended historical window

## 4. Other Schedule Patterns You Can Try

- Every 15 min: `*/15 * * * *`
- Every day 02:30 UTC: `30 2 * * *`
- Every Monday 09:00 UTC: `0 9 * * 1`
- Last day of month is not native cron; model it with daily schedule + branching condition

## 5. How to Run and Observe

1. Start Airflow.
2. In UI, turn on one DAG at a time.
3. Trigger manual run to inspect logs.
4. For catchup DAGs, keep `start_date` in past and observe multiple scheduled runs.

PowerShell helper commands:

```powershell
docker compose up airflow-init
docker compose up -d
docker compose logs -f airflow-scheduler
```

## 6. Optional: Trigger a Date-Range Backfill from CLI

Inside the scheduler container, you can run a constrained backfill for a DAG:

```powershell
docker compose exec airflow-scheduler airflow dags backfill \
  --start-date 2026-01-01 \
  --end-date 2026-02-01 \
  day2_monthly_backfill_45d_logic_demo
```

Use this to see how the correct interval-based 45-day logic changes month by month.
