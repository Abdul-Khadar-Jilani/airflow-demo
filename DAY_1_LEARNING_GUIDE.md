# Day 1: Airflow Basics - Operators, Schedulers, Executors, Metadata DB

## Overview Map
This diagram shows how components connect:

```
┌─────────────────────────────────────────────────────────┐
│                    AIRFLOW                              │
│                                                           │
│  ┌──────────────────────────────────────────────────┐  │
│  │     DAG (Directed Acyclic Graph)                 │  │
│  │  = Your workflow definition (hello_airflow.py)  │  │
│  │                                                   │  │
│  │  ┌────────┐    ┌──────────┐    ┌────────────┐  │  │
│  │  │ Task 1 │───▶│ Task 2   │───▶│ Task 3     │  │  │
│  │  └────────┘    └──────────┘    └────────────┘  │  │
│  │    (Operator)   (Operator)       (Operator)     │  │
│  └──────────────────────────────────────────────────┘  │
│                        ▲                                │
│                        │                                │
│  ┌─────────────────────────────────────────────────┐  │
│  │ SCHEDULER (Monitoring & Triggering)             │  │
│  │ - Watches DAGs for work to do                   │  │
│  │ - Creates task instances based on schedule     │  │
│  │ - Puts them in queue for EXECUTOR               │  │
│  └─────────────────────────────────────────────────┘  │
│                        ▼                                │
│  ┌─────────────────────────────────────────────────┐  │
│  │ EXECUTOR: LocalExecutor (Running on 1 machine)  │  │
│  │ - Takes tasks from queue                        │  │
│  │ - Runs them sequentially or in parallel         │  │
│  │ - Records results back to metadata DB           │  │
│  └─────────────────────────────────────────────────┘  │
│                        ▼                                │
│  ┌─────────────────────────────────────────────────┐  │
│  │ METADATA DB (PostgreSQL)                        │  │
│  │ - Task status (running/success/failed)          │  │
│  │ - DAG state                                      │  │
│  │ - Connection & Variable storage                 │  │
│  │ - Logs location metadata                        │  │
│  └─────────────────────────────────────────────────┘  │
│                                                           │
└─────────────────────────────────────────────────────────┘
```

---

## 1. WHAT IS A DAG? (Directed Acyclic Graph)

### Definition
A DAG is a Python file that defines your workflow as a set of **tasks** and their **dependencies**.

### Your Example: hello_airflow.py
```python
@dag(
    dag_id="hello_airflow",           # Unique name
    schedule="@daily",                # Run once per day
    start_date=datetime(2024, 1, 1),  # History starts here
    catchup=False,                     # Don't backfill old runs
)
def hello_airflow_dag():              # Function name doesn't matter
    @task
    def say_hello() -> str:
        return "Hello from Airflow"
    
    @task
    def say_what_i_learned(message: str) -> None:
        print(f"Message from upstream task: {message}")
    
    # DEPENDENCY: say_what_i_learned waits for say_hello
    say_what_i_learned(say_hello())

hello_airflow_dag()  # Register the DAG
```

### Key Points
- **dag_id**: Unique identifier in the system
- **schedule**: When to run (cron or preset like `@daily`, `*/15 * * * *`)
- **start_date**: When does historical data start? (used for backfills)
- **catchup=False**: Don't fill in past runs; only run from now onwards
- **@task**: Each function is an Airflow task (operator)
- **Dependencies**: Function calls create task dependencies

---

## 2. WHAT IS A TASK? (The actual work)

### Definition
A task is **the smallest unit of work** in a DAG. When you call `@task`, you're creating a task operator.

### Three tasks in your DAGs:

#### Task 1: `say_hello()` (in hello_airflow.py)
```python
@task
def say_hello() -> str:
    return "Hello from Airflow"
```
- **Type**: A Python function task
- **Input**: None
- **Output**: A string "Hello from Airflow"
- **Expected Log Output**:
  ```
  [2026-03-24 08:00:00,123] {taskinstance.py:1234} INFO - Task exited with return value b'Hello from Airflow'
  [2026-03-24 08:00:00,125] {taskinstance.py:1240} INFO - 0 downstream tasks and 0 callback(s) scheduled.
  ```

#### Task 2: `say_what_i_learned()` (receives output from Task 1)
```python
@task
def say_what_i_learned(message: str) -> None:
    print(f"Message from upstream task: {message}")
    print("You just executed your first TaskFlow DAG.")
```
- **Type**: Python function task
- **Input**: String from `say_hello()`
- **Output**: None (but prints to stdout)
- **Expected Log Output**:
  ```
  Message from upstream task: Hello from Airflow
  You just executed your first TaskFlow DAG.
  ```

#### Task 3: `extract()`, `transform()`, `load()` (in learning_pipeline.py)
```python
@task
def extract() -> dict:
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
```
- **Flow**: extract() → transform() → load()
- **Data passing**: Via Python return values (Airflow converts to XCom)
- **Expected Log Output**:
  ```
  [extract]
  Task exited with return value b'{"name":"airflow","level":"beginner"}'
  
  [transform]
  Task exited with return value b'{"name":"AIRFLOW","level":"BEGINNER","status":"IN_PROGRESS"}'
  
  [load]
  Loaded record: {'name': 'AIRFLOW', 'level': 'BEGINNER', 'status': 'IN_PROGRESS'}
  ```

---

## 3. WHAT IS AN OPERATOR?

### Definition
An **operator** is a task template. It defines WHAT KIND of work to execute.

### Operators in Your Setup

#### Option 1: TaskFlow @task (Python Functions)
All your tasks use this:
```python
@task
def say_hello() -> str:
    return "Hello from Airflow"  # Regular Python code
```
- **Type**: `PythonOperator` (under the hood)
- **Cost**: Low CPU, good for debugging
- **Best For**: Data transformation, APIs, business logic

#### Option 2: Traditional Operators (if you wanted to use them)
```python
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Bash operator (run shell commands)
BashOperator(
    task_id="run_script",
    bash_command="echo 'Hello from bash'"
)

# Python operator (run a function)
PythonOperator(
    task_id="my_task",
    python_callable=some_function
)
```

### Key Point
Each operator **determines HOW the work is executed**:
- `BashOperator` → runs shell scripts
- `PythonOperator` → runs Python functions
- `HttpOperator` → makes HTTP requests
- `S3Operator` → interacts with S3 buckets
- `TimeDeltaSensor` → waits for time to pass
- Your `@task` → Python function executed by **PythonOperator**

---

## 4. WHAT IS A SCHEDULER?

### Definition
The **scheduler** is the "manager" that:
1. Reads all DAG files
2. Parses them to understand dependencies
3. Checks if tasks are ready to run (based on schedule)
4. Submits tasks to the executor

### In Your Setup
The **scheduler** runs in its own Docker container:

#### Configuration (docker-compose.yml)
```yaml
airflow-scheduler:
    <<: *airflow-common
    command: scheduler    # This starts the scheduler
    restart: always
```

#### What It Does
1. **Every 1 second**:
   - Checks all DAG files for changes
   - Re-parses changed DAGs
   - Evaluates if tasks are ready

2. **When a schedule is met**:
   - Example: `hello_airflow` has `schedule="@daily"`
   - At daily interval (e.g., 00:00 UTC), it creates a DAG run
   - Creates task instances for `say_hello` and `say_what_i_learned`
   - Puts them in the executor queue

3. **Monitors task progress**:
   - Listens to executor status updates
   - Updates metadata DB with success/failure

### Expected Scheduler Logs
Run this in terminal:
```powershell
docker compose logs -f airflow-scheduler
```

You'll see logs like:
```
[2026-03-24 10:25:00,123] {scheduler.py:456} INFO - Heartbeat starting
[2026-03-24 10:25:00,234] {dag_file_processor.py:789} INFO - Parsing DAG file /opt/airflow/dags/hello_airflow.py
[2026-03-24 10:25:00,567] {dag_file_processor.py:800} INFO - DAG hello_airflow parsed in 0.45 seconds
[2026-03-24 10:25:01,100] {scheduler.py:678} INFO - Scheduling DAG run for dag_id=hello_airflow, execution_date=2026-03-24T00:00:00+00:00
[2026-03-24 10:25:01,200] {scheduler.py:700} INFO - Creating 2 task instances for DAG hello_airflow
[2026-03-24 10:25:01,220] {scheduler.py:710} INFO - Submitting tasks to executor
```

### Key scheduler settings in your setup:
```yaml
AIRFLOW__DAG_PROCESSOR__BUNDLE_REFRESH_CHECK_INTERVAL: "5"  # Check every 5s
AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL: "10"              # Refresh every 10s
AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL: "5"      # Re-parse every 5s
```
(Normally these are much slower: 5s, 300s, 30s. You changed them for faster development!)

---

## 5. WHAT IS AN EXECUTOR?

### Definition
The **executor** is the "worker" that actually **runs the tasks** submitted by the scheduler.

### Executors: Types

#### You're Using: LocalExecutor
```yaml
AIRFLOW__CORE__EXECUTOR: LocalExecutor
```

**LocalExecutor features:**
- Runs tasks **on the same machine** as the scheduler
- Runs them **one at a time** (sequentially by default)
- Good for: learning, small workflows, single-machine deployments
- Bad for: high-concurrency, distributed systems

**Other popular executors:**
```
CeleryExecutor    → Distributed (multiple machines via message broker)
KubernetesExecutor → Each task runs in a separate K8s pod
SequentialExecutor → Very restrictive, one task at a time, no parallelism
```

### Execution Flow in LocalExecutor

```
Scheduler                    LocalExecutor
   ↓                              ↑
say_hello (ready) ───────────────▶ Run say_hello
                                   ↓
                            print("Hello from Airflow")
                                   ↓
                           Task success ←──┐
                                           │
                             Return value  │
                          (stored in XCom)─┘
                                   ↓
say_what_i_learned (ready) ──────▶ Run say_what_i_learned
                                   ↓
                    print("Message from upstream...")
                                   ↓
                           Task success
```

### Expected Executor Behavior
You won't see many executor logs; instead, you see **task logs** in:
```
logs/
  dag_id=hello_airflow/
    run_id=manual__2026-03-24T075000.000000+0000/
      task_id=say_hello/
        attempt=1.log  ← Task's actual output
```

---

## 6. WHAT IS THE METADATA DATABASE?

### Definition
The **metadata DB** is the **source of truth** for all Airflow state:
- What DAGs exist?
- What's the status of each task?
- When did it run?
- Did it succeed or fail?
- Where are the logs?

### In Your Setup
```yaml
postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
```

A **PostgreSQL database** running in Docker stores:

| Table | Purpose |
|-------|---------|
| `dag` | All DAG definitions |
| `dag_run` | Each execution of a DAG (e.g., run on 2026-03-24 00:00:00) |
| `task_instance` | Each task execution (status, start/end time, duration) |
| `log` | Links to task log files |
| `variable` | User-defined variables (for DAG config) |
| `connection` | DB/API credentials |
| `xcom` | Inter-task data passing |

### How It Gets Updated

1. **Scheduler creates DAG run:**
   ```
   ✓ Inserts row in 'dag_run' table
   ✓ Inserts 2 rows in 'task_instance' table (say_hello, say_what_i_learned)
   ```

2. **Executor runs say_hello:**
   ```
   ✓ Updates 'task_instance' status: QUEUED → RUNNING
   ✓ Records start_date timestamp
   ✓ Task completes
   ✓ Updates status: RUNNING → SUCCESS
   ✓ Records end_date timestamp, duration
   ✓ Stores return value in 'xcom' table
   ```

3. **Executor runs say_what_i_learned:**
   ```
   ✓ Fetches data from 'xcom' table (output from say_hello)
   ✓ Updates status: QUEUED → RUNNING → SUCCESS
   ✓ Records end_date
   ```

4. **DAG run completes:**
   ```
   ✓ Updates 'dag_run' status to SUCCESS
   ✓ All metadata available in UI
   ```

### Expected Database State (via UI)
Go to **http://localhost:8080** → **Graph View** for `hello_airflow`:

```
say_hello
  ✓ Status: Success
  ✓ Duration: 0.34s
  ✓ Start date: 2026-03-24 10:25:00
  ✓ End date: 2026-03-24 10:25:00.34
   ↓
say_what_i_learned
  ✓ Status: Success
  ✓ Duration: 0.12s
  ✓ Start date: 2026-03-24 10:25:00.35
  ✓ End date: 2026-03-24 10:25:00.47
```

All this info is **stored in PostgreSQL** and read by the UI!

---

## 7. HANDS-ON LEARNING EXERCISE

### Step 1: Start Airflow
```powershell
# Activate venv
.\\.venv\\Scripts\\Activate.ps1

# Start
docker compose up -d
```

### Step 2: Watch the Scheduler in Real Time
Open a **new PowerShell terminal** and run:
```powershell
cd c:\codes\airflow_demo
docker compose logs -f airflow-scheduler
```

**Look for these log lines:**
- "Heartbeat starting" (scheduler is alive)
- "Parsing DAG file" (reading your .py files)
- "Scheduling DAG run" (creating task instances)
- "Submitting tasks to executor" (sending work to LocalExecutor)

### Step 3: Open Airflow UI
1. Go to **http://localhost:8080**
2. Login: `admin` / `admin`
3. Find `hello_airflow` DAG
4. Toggle the ON/OFF switch to **enable** it
5. Click the **play button** to manually trigger a run

### Step 4: Check Task Logs
1. In the `hello_airflow` DAG, click **Graph View**
2. Click on the `say_hello` task
3. Click **Logs** tab
4. **Expected log output:**
   ```
   [2026-03-24 10:25:00,123] {python.py:456} INFO - Starting Task Execution
   [2026-03-24 10:25:00,234] {python.py:500} INFO - Task exited with return value b'Hello from Airflow'
   [2026-03-24 10:25:00,300] {taskinstance.py:1240} INFO - 0 downstream tasks and 0 callback(s) scheduled
   [2026-03-24 10:25:00,456] {taskinstance.py:1998} INFO - Task instance state = success
   ```

5. Click on `say_what_i_learned` task
6. **Expected log output:**
   ```
   Message from upstream task: Hello from Airflow
   You just executed your first TaskFlow DAG.
   ```

### Step 5: Visual Learning Pattern

| Component | Where to Check | What You'll See |
|-----------|----------------|-----------------|
| **DAG** | Graph View | Tasks + connections |
| **Scheduler** | Terminal (logs -f) | "Scheduling DAG run", "Submitting tasks" |
| **Executor** | No direct logs | Task status changes in UI |
| **Metadata DB** | UI Table View | Historical runs, task stats |
| **Logs** | Task→Logs tab | print() output and Airflow logs |

---

## 8. KEY CONCEPTS SUMMARY

### The Journey of One Task

```
1. You create hello_airflow.py with @task decorator
   ↓
2. DAG Processor reads the file, parses it
   ↓
3. Scheduler sees schedule="@daily" and 2026-03-24 is a scheduled time
   ↓
4. Scheduler creates a "DAG run" (execution for this date)
   ↓
5. Scheduler creates "task instances" for say_hello and say_what_i_learned
   ↓
6. Updates Metadata DB: task_instance status = SCHEDULED
   ↓
7. Puts tasks in executor queue
   ↓
8. LocalExecutor picks task from queue
   ↓
9. Executor runs the Python function: return "Hello from Airflow"
   ↓
10. Updates Metadata DB: task_instance status = RUNNING, then = SUCCESS
   ↓
11. Stores return value in 'xcom' table (for next task to access)
   ↓
12. Next task (say_what_i_learned) becomes ready (dependency satisfied)
   ↓
13. Executor runs say_what_i_learned with data from XCom
   ↓
14. Task completes, updates Metadata DB
   ↓
15. DAG run status = SUCCESS (all tasks done)
   ↓
16. UI shows everything in Graph View with green checkmarks
```

---

## 9. Expected Logs by Component

### Scheduler Logs (docker compose logs -f airflow-scheduler)
```
INFO - Heartbeat starting
INFO - Parsing DAG file /opt/airflow/dags/hello_airflow.py
INFO - DAG hello_airflow parsed in 0.45 seconds
INFO - Scheduling DAG run for dag_id=hello_airflow, execution_date=2026-03-24T00:00:00+00:00
INFO - Creating 2 task instances for DAG hello_airflow
INFO - Submitting tasks to executor
```

### Task Logs (UI → Task → Logs)
```
[2026-03-24 10:25:00,123] {taskinstance.py:1234} INFO - Starting Task Execution
[2026-03-24 10:25:00,234] {python.py:500} INFO - Running task <Task>
Hello from Airflow
[2026-03-24 10:25:00,300] {python.py:510} INFO - Task exited with return value b'Hello from Airflow'
```

### Metadata DB (via UI Table View)
```
DAG: hello_airflow
├─ Run ID: manual__2026-03-24T075000.000000+0000
│  ├─ Task: say_hello → SUCCESS (0.34s)
│  └─ Task: say_what_i_learned → SUCCESS (0.12s)
└─ Overall Status: SUCCESS (0.46s)
```

---

## 10. Next Steps for Practice

After you run this:
1. **Trigger a manual run** and watch the logs in real time
2. **Note the schedule times** for `learning_pipeline` (every 15 minutes)
3. **Check XCom** to see data passing between tasks (Admin → XCom section)
4. **Understand Task Instance states**: SCHEDULED → QUEUED → RUNNING → SUCCESS
5. **Compare scheduled vs manual runs** (different run_id format)

---

## Common Questions Answered

**Q: Why does my DAG not appear in the UI?**
A: The scheduler needs 20-40 seconds to parse DAGs. Check scheduler logs with `docker compose logs airflow-scheduler | grep -i "parsing\|dag"`.

**Q: What's the difference between a DAG and a DAG run?**
A: **DAG** = template (hello_airflow.py). **DAG run** = one execution (2026-03-24 noon).

**Q: Why are there multiple run_id formats?**
A: **manual__** = triggered by clicking play button. **scheduled__** = created by scheduler based on schedule.

**Q: What does "catchup=False" mean?**
A: Don't create backfilled runs for past dates. Only run from now onwards.

**Q: Where are the logs stored?**
A: `./logs/dag_id=hello_airflow/run_id=.../task_id=.../attempt=1.log`

**Q: What if a task fails?**
A: Status changes to FAILED, metadata DB records it, UI shows red. Check logs to debug.
