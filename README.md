# Airflow Learning Project (Windows + Docker)

This project is designed to help you learn Apache Airflow by doing.
You will run Airflow locally with Docker and practice with simple DAGs.

## 1. Prerequisites

- Docker Desktop installed and running
- At least 4 GB RAM available for Docker
- PowerShell terminal
- uv installed (already present on your machine)

## 2. Local Python Environment with uv

Create virtual environment:

```powershell
uv venv .venv
```

Activate in PowerShell:

```powershell
.\\.venv\\Scripts\\Activate.ps1
```

Install project dev dependencies (from `pyproject.toml`):

```powershell
uv sync --dev
```

Run lint checks on DAG code:

```powershell
uv run ruff check dags
```

Note: Airflow runtime itself is inside Docker containers, while uv manages your local Python tooling safely and quickly.

## 3. Start Airflow

From this folder, run:

```powershell
docker compose up airflow-init
docker compose up -d
```

Open Airflow UI at:

- http://localhost:8080
- Username: `admin`
- Password: `admin`

Stop everything:

```powershell
docker compose down
```

Stop and remove DB volume too (full reset):

```powershell
docker compose down -v
```

## 4. First Things to Explore in UI

1. Go to DAGs list and find `hello_airflow` and `learning_pipeline`.
2. Turn each DAG on.
3. Trigger a manual run.
4. Open Graph view.
5. Open task logs and read output lines.

## 5. What You Will Learn from Included DAGs

- `hello_airflow`: basic TaskFlow API and task dependency
- `learning_pipeline`: extract/transform/load pattern and XCom data passing

## 6. 10-Day Learning Plan

### Day 1: Basics and Terminology

- Learn: DAG, task, operator, scheduler, executor, metadata DB
- Do: run both DAGs and inspect logs

### Day 2: Scheduling and Catchup

- Edit `schedule` in one DAG (for example `@hourly`)
- Test `catchup=True` and see backfills

### Day 3: Retries and Failure Handling

- Add `retries=2` and `retry_delay`
- Raise an exception once in a task and inspect retry behavior

### Day 4: Task Dependencies and Trigger Rules

- Create 4 tasks with branching paths
- Use trigger rules like `all_success` and `one_success`

### Day 5: Variables and Connections

- Create Airflow Variables in UI
- Read variables in DAG code
- Add one HTTP or Postgres connection in UI

### Day 6: Jinja and Templates

- Use `{{ ds }}` and execution date variables in logs
- Pass runtime params to tasks

### Day 7: Data Intervals and Backfills

- Run backfills for date ranges
- Compare manual run vs scheduled run context

### Day 8: Sensors and External Dependencies

- Add a `TimeDeltaSensor` or file-based sensor
- Observe worker slot usage

### Day 9: Modular DAG Code

- Move helper functions into a `dags/utils` module
- Keep DAG file clean and readable

### Day 10: Mini Project

- Build one realistic DAG:
  - read from API or CSV
  - transform data
  - write local output
  - add retries and alerts

## 7. Practice Challenges

1. Add a third DAG named `daily_report` with 3 tasks and retries.
2. Add one intentional failure and prove retry behavior in logs.
3. Add a `@weekly` DAG and explain why it runs on interval end.
4. Add a custom task parameter from DAG run config.

## 8. Useful Commands

View running services:

```powershell
docker compose ps
```

Follow scheduler logs:

```powershell
docker compose logs -f airflow-scheduler
```

Follow API server logs:

```powershell
docker compose logs -f airflow-api-server
```

## 9. Common Windows Issues

- If Docker says WSL integration issue, restart Docker Desktop and retry.
- If port 8080 is busy, change `8080:8080` in `docker-compose.yml`.
- If DAGs do not appear, wait 20-40 seconds for parsing.
- If permission errors appear, keep `AIRFLOW_UID=50000` as provided.

## 10. DAG Stale Cache & Bundle Refresh

If you delete a DAG file but still see its logs or the message "Not time to refresh bundle dags-folder":

1. **Stale logs:** Airflow keeps historical task logs even after DAG deletion. To clean:
   ```powershell
   docker compose down
   Get-ChildItem .\logs\dag_id=* -Recurse | Remove-Item -Force -Recurse
   Get-ChildItem .\logs\dag_processor -Recurse | Remove-Item -Force -Recurse
   docker compose up airflow-init
   docker compose up -d
   ```

2. **Speed up DAG refresh during development** (docker-compose.yml):
   ```yaml
   AIRFLOW__DAG_PROCESSOR__BUNDLE_REFRESH_CHECK_INTERVAL: "5"
   AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL: "10"
   AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL: "5"
   ```
   This checks every 5s, refreshes every 10s, and re-parses DAG files every 5s (instead of defaults: 5s, 300s, 30s).

## 11. Next Learning Topics (After Basics)

- Dynamic task mapping
- Task groups
- Deferrable operators
- Airflow REST API
- Deploying on Kubernetes
