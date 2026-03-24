from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task


@dag(
    dag_id="hello_airflow",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["learning", "basics"],
)
def hello_airflow_dag():
    @task
    def say_hello() -> str:
        return "Hello from Airflow"

    @task
    def say_what_i_learned(message: str) -> None:
        print(f"Message from upstream task: {message}")
        print("You just executed your first TaskFlow DAG.")

    say_what_i_learned(say_hello())


hello_airflow_dag()
