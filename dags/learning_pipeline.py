from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task


@dag(
    dag_id="learning_pipeline",
    schedule="*/15 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["learning", "pipeline", "xcom"],
)
def learning_pipeline_dag():
    @task
    def extract() -> dict:
        # Simulate incoming source data.
        return {"name": "airflow", "level": "beginner"}

    @task
    def transform(source: dict) -> dict:
        return {
            "name": source["name"].upper(),
            "level": source["level"].upper(),
            "status": "IN_PROGRESS",
        }

    @task
    def load(record: dict) -> None:
        print(f"Loaded record: {record}")

    load(transform(extract()))


learning_pipeline_dag()
