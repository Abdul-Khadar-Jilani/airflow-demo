from datetime import datetime

from airflow.decorators import dag, task
@dag(
    dag_id="new_dag",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["learning", "new"],
)
def new_dag():
    @task
    def task_one() -> str:
        return "This is task one."

    @task
    def task_two(message: str) -> None:
        print(f"Message from task one: {message}")
        print("This is task two.")

    task_two(task_one())


new_dag()
