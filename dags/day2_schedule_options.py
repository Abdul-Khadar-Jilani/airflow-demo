# pyright: reportMissingImports=false
from __future__ import annotations

from datetime import datetime, timedelta

import requests
from airflow.decorators import dag, task

JSON_PLACEHOLDER_TODO_URL = "https://jsonplaceholder.typicode.com/todos/1"
OPEN_METEO_CURRENT_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=28.6139&longitude=77.2090&current=temperature_2m"
)


@dag(
    dag_id="day2_daily_no_catchup_api",
    schedule="@daily",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["day2", "schedule", "daily", "no-catchup", "api"],
)
def day2_daily_no_catchup_api_dag():
    @task
    def fetch_daily_snapshot() -> dict:
        response = requests.get(JSON_PLACEHOLDER_TODO_URL, timeout=30)
        response.raise_for_status()
        payload = response.json()
        print(f"Fetched daily payload: {payload}")
        return payload

    @task
    def summarize(payload: dict) -> None:
        print("Daily no-catchup run completed.")
        print(f"Todo title: {payload['title']}")

    summarize(fetch_daily_snapshot())


day2_daily_no_catchup_api_dag()


@dag(
    dag_id="day2_daily_with_catchup_api",
    schedule="@daily",
    start_date=datetime(2026, 2, 20),
    catchup=True,
    tags=["day2", "schedule", "daily", "catchup", "api"],
)
def day2_daily_with_catchup_api_dag():
    @task
    def fetch_for_interval(logical_date: datetime) -> dict:
        response = requests.get(JSON_PLACEHOLDER_TODO_URL, timeout=30)
        response.raise_for_status()
        payload = response.json()
        payload["logical_date"] = logical_date.isoformat()
        print(f"Backfill daily logical_date: {logical_date.isoformat()}")
        return payload

    @task
    def summarize(payload: dict) -> None:
        print("Daily catchup run completed.")
        print(f"Logical date used: {payload['logical_date']}")

    summarize(fetch_for_interval())


day2_daily_with_catchup_api_dag()


@dag(
    dag_id="day2_hourly_no_catchup_api",
    schedule="@hourly",
    start_date=datetime(2026, 3, 20),
    catchup=False,
    tags=["day2", "schedule", "hourly", "no-catchup", "api"],
)
def day2_hourly_no_catchup_api_dag():
    @task
    def fetch_current_weather() -> dict:
        response = requests.get(OPEN_METEO_CURRENT_URL, timeout=30)
        response.raise_for_status()
        payload = response.json()
        print(f"Fetched hourly weather payload keys: {list(payload.keys())}")
        return payload

    @task
    def summarize(payload: dict) -> None:
        current = payload.get("current", {})
        print("Hourly no-catchup run completed.")
        print(f"Current weather snapshot: {current}")

    summarize(fetch_current_weather())


day2_hourly_no_catchup_api_dag()


@dag(
    dag_id="day2_hourly_with_catchup_api",
    schedule="@hourly",
    start_date=datetime(2026, 3, 27),
    catchup=True,
    tags=["day2", "schedule", "hourly", "catchup", "api"],
)
def day2_hourly_with_catchup_api_dag():
    @task
    def fetch_hourly_with_context(logical_date: datetime) -> dict:
        response = requests.get(OPEN_METEO_CURRENT_URL, timeout=30)
        response.raise_for_status()
        payload = response.json()
        payload["logical_date"] = logical_date.isoformat()
        print(f"Backfill hourly logical_date: {logical_date.isoformat()}")
        return payload

    @task
    def summarize(payload: dict) -> None:
        print("Hourly catchup run completed.")
        print(f"Logical date used: {payload['logical_date']}")

    summarize(fetch_hourly_with_context())


day2_hourly_with_catchup_api_dag()


@dag(
    dag_id="day2_monthly_no_catchup_api",
    schedule="0 6 1 * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["day2", "schedule", "monthly", "no-catchup", "api"],
)
def day2_monthly_no_catchup_api_dag():
    @task
    def fetch_monthly_snapshot() -> dict:
        response = requests.get(JSON_PLACEHOLDER_TODO_URL, timeout=30)
        response.raise_for_status()
        payload = response.json()
        print("Monthly no-catchup run completed.")
        return payload

    @task
    def summarize(payload: dict) -> None:
        print(f"Monthly snapshot title: {payload['title']}")

    summarize(fetch_monthly_snapshot())


day2_monthly_no_catchup_api_dag()


@dag(
    dag_id="day2_monthly_with_catchup_api",
    schedule="0 6 1 * *",
    start_date=datetime(2025, 11, 1),
    catchup=True,
    tags=["day2", "schedule", "monthly", "catchup", "api"],
)
def day2_monthly_with_catchup_api_dag():
    @task
    def fetch_monthly_for_interval(data_interval_end: datetime) -> dict:
        response = requests.get(JSON_PLACEHOLDER_TODO_URL, timeout=30)
        response.raise_for_status()
        payload = response.json()
        payload["data_interval_end"] = data_interval_end.isoformat()
        print(f"Monthly catchup data_interval_end: {data_interval_end.isoformat()}")
        return payload

    @task
    def summarize(payload: dict) -> None:
        print("Monthly catchup run completed.")
        print(f"Data interval end used: {payload['data_interval_end']}")

    summarize(fetch_monthly_for_interval())


day2_monthly_with_catchup_api_dag()


@dag(
    dag_id="day2_monthly_backfill_45d_logic_demo",
    schedule="0 7 1 * *", #meaning: "At 07:00 on day-of-month 1"
    start_date=datetime(2025, 12, 1),
    catchup=True,
    tags=["day2", "schedule", "monthly", "catchup", "45d", "api"],
)
def day2_monthly_backfill_45d_logic_demo_dag():
    @task
    def naive_today_based_window() -> dict:
        # This is intentionally wrong for backfill.
        # Every backfill run will fetch the same last 45 days from runtime "today".
        today_utc = datetime.utcnow().date()
        start_date = today_utc - timedelta(days=45)
        url = (
            "https://archive-api.open-meteo.com/v1/archive"
            "?latitude=28.6139&longitude=77.2090"
            f"&start_date={start_date.isoformat()}"
            f"&end_date={today_utc.isoformat()}"
            "&daily=temperature_2m_max,temperature_2m_min"
            "&timezone=UTC"
        )
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        payload = response.json()
        print(f"Naive window URL: {url}")
        print(
            "Naive window fetched days: "
            f"{len(payload.get('daily', {}).get('time', []))}"
        )
        return {
            "mode": "naive_today_based",
            "start_date": start_date.isoformat(),
            "end_date": today_utc.isoformat(),
            "count": len(payload.get("daily", {}).get("time", [])),
        }

    @task
    def correct_interval_based_window(data_interval_end: datetime) -> dict:
        # This is correct for backfill.
        # Each backfill run fetches the 45-day window relative to that run's interval.
        interval_end = data_interval_end.date()
        start_date = interval_end - timedelta(days=45)
        url = (
            "https://archive-api.open-meteo.com/v1/archive"
            "?latitude=28.6139&longitude=77.2090"
            f"&start_date={start_date.isoformat()}"
            f"&end_date={interval_end.isoformat()}"
            "&daily=temperature_2m_max,temperature_2m_min"
            "&timezone=UTC"
        )
        response = requests.get(url, timeout=60)
        response.raise_for_status()
        payload = response.json()
        print(f"Correct window URL: {url}")
        print(
            "Correct window fetched days: "
            f"{len(payload.get('daily', {}).get('time', []))}"
        )
        return {
            "mode": "correct_interval_based",
            "start_date": start_date.isoformat(),
            "end_date": interval_end.isoformat(),
            "count": len(payload.get("daily", {}).get("time", [])),
            "data_interval_end": data_interval_end.isoformat(),
        }

    @task
    def compare_results(naive_result: dict, correct_result: dict) -> None:
        print("Comparison of 45-day window logic")
        print(f"Naive result: {naive_result}")
        print(f"Correct result: {correct_result}")

    compare_results(naive_today_based_window(), correct_interval_based_window())


day2_monthly_backfill_45d_logic_demo_dag()
