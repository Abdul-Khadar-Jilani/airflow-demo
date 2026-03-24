# Day 1 - Log Reference Guide

Quick lookup for understanding logs from each Airflow component.

---

## Scheduler Logs (docker compose logs -f airflow-scheduler)

### What it tells you
The scheduler's job is:
1. Read DAG files
2. Check if any tasks are ready to run
3. Send them to the executor
4. Monitor their progress

### Common Log Patterns

#### Pattern 1: DAG Parsing (every 5-30 seconds)
```
[2026-03-24 10:25:00,123] {dag_file_processor.py:456} INFO - Parsing DAG file /opt/airflow/dags/hello_airflow.py
[2026-03-24 10:25:00,234] {dag_file_processor.py:500} INFO - DAG hello_airflow parsed in 0.45 seconds
```
**Meaning:** ✅ DAG file is valid, scheduler understands task dependencies  
**Action:** None needed, this is normal

#### Pattern 2: Creating DAG Run
```
[2026-03-24 10:25:00,567] {scheduler.py:678} INFO - Scheduling DAG run for dag_id=hello_airflow, execution_date=2026-03-24T00:00:00+00:00
[2026-03-24 10:25:00,600] {scheduler.py:700} INFO - Created <DagRun hello_airflow @ 2026-03-24 00:00:00+00:00: manual__..., state:RUNNING>
```
**Meaning:** ✅ Scheduler created a new run (either scheduled or manual trigger)  
**Action:** Check UI to see the run appear

#### Pattern 3: Scheduling Tasks
```
[2026-03-24 10:25:00,700] {scheduler.py:720} INFO - Scheduling 2 tasks into queue for DAG hello_airflow
[2026-03-24 10:25:00,750] {executor.py:456] INFO - [DAG hello_airflow] Task say_hello scheduled to <LocalExecutor>, queue=default
[2026-03-24 10:25:00,760] {executor.py:456} INFO - [DAG hello_airflow] Task say_what_i_learned scheduled to <LocalExecutor>, queue=default
```
**Meaning:** ✅ Tasks are being submitted to LocalExecutor  
**Action:** Check UI—tasks should show QUEUED state

#### Pattern 4: Task Success Update
```
[2026-03-24 10:25:01,100] {scheduler.py:890} INFO - Updating state of TaskInstance <TaskInstance hello_airflow.say_hello 2026-03-24 00:00:00+00:00 [running]>
[2026-03-24 10:25:01,150] {taskinstance.py:1234} INFO - Task instance state changed to success
```
**Meaning:** ✅ Task completed successfully, metadata DB updated  
**Action:** UI will show green checkmark on the task

#### Pattern 5: Task Failure Update
```
[2026-03-24 10:25:01,100] {scheduler.py:890} INFO - Updating state of TaskInstance <TaskInstance hello_airflow.say_hello 2026-03-24 00:00:00+00:00 [running]>
[2026-03-24 10:25:01,150] {taskinstance.py:1234} ERROR - Task failed: Exception intentional error for learning
```
**Meaning:** ❌ Task encountered an exception  
**Action:** Check task logs for full error trace

---

## Task Logs (UI → DAG → Graph → Task → Logs)

### What it tells you
The actual output of your Python code, plus Airflow execution details.

### Common Log Patterns

#### Pattern 1: Task Starting
```
[2026-03-24 10:25:00,500] {taskinstance.py:1050} INFO - Starting Task Execution
[2026-03-24 10:25:00,600] {python_operator.py:200} INFO - Running task say_hello
```
**Meaning:** ✅ LocalExecutor picked up the task and started running your Python code  
**Action:** Next, you'll see your function's output

#### Pattern 2: Your Print Statements
```
Message from upstream task: Hello from Airflow
You just executed your first TaskFlow DAG.
```
**Meaning:** Output from your `print()` statements  
**Action:** These tell you what your task did

#### Pattern 3: Task Return Value (XCom)
```
[2026-03-24 10:25:00,700] {python_operator.py:250] INFO - Task exited with return value b'Hello from Airflow'
```
**Meaning:** ✅ Your function returned successfully and the value is stored in XCom  
**Action:** Next task can receive this value

#### Pattern 4: Task Success
```
[2026-03-24 10:25:00,800] {taskinstance.py:1998} INFO - Task instance state = success
[2026-03-24 10:25:00,850] {taskinstance.py:2000} INFO - 1 downstream tasks and 0 callback(s) scheduled.
```
**Meaning:** ✅ Task fully completed, ready for downstream tasks  
**Action:** UI will update to show SUCCESS

#### Pattern 5: Task Failure
```
[2026-03-24 10:25:00,500] {python_operator.py:300} ERROR - Task failed with exception:
Traceback (most recent call last):
  File "/opt/airflow/models/taskinstance.py", line 1234, in _execute_task
    result = self.execute()
  File "/opt/airflow/operators/python.py", line 456, in execute
    return self.python_callable(*op_args, **op_kwargs)
  File "/opt/airflow/dags/hello_airflow.py", line 25, in say_hello
    raise Exception("Intentional error for learning")
Exception: Intentional error for learning
[2026-03-24 10:25:00,600] {taskinstance.py:2050} INFO - Task instance state = failed
```
**Meaning:** ❌ Your code raised an exception  
**Action:** Read the traceback, find the line in your code, fix the issue

#### Pattern 6: Receiving Data from Upstream (XCom)
```
[2026-03-24 10:25:01,000] {taskinstance.py:1500} INFO - Task received input from XCom:
key=return_value, dag_id=hello_airflow.say_hello, value=b'Hello from Airflow'
```
**Meaning:** ✅ Task got data from previous task's return value  
**Action:** Your parameter is populated with this value

---

## API Server Logs (docker compose logs -f airflow-api-server)

### What it tells you
The REST API server that powers the UI.

### Common Log Patterns

#### Pattern 1: API Server Healthy
```
[2026-03-24 10:20:00,100] {api_server.py:456} INFO - Starting API Server
[2026-03-24 10:20:05,200] {api_server.py:500} INFO - Server is running on 0.0.0.0:8080
```
**Meaning:** ✅ UI will be responsive at http://localhost:8080  
**Action:** Open browser and login

#### Pattern 2: API Request (Trigger DAG)
```
[2026-03-24 10:25:00,100] {api.py:234} INFO - POST /api/v1/dags/hello_airflow/dagRuns - trigger DAG run
[2026-03-24 10:25:00,200] {api.py:250} INFO - Created DagRun: manual__2026-03-24T102500...
```
**Meaning:** ✅ You clicked "Trigger DAG" and the API accepted it  
**Action:** Check UI—the run should appear

#### Pattern 3: Pause/Unpause DAG
```
[2026-03-24 10:25:00,100] {api.py:456} INFO - PATCH /api/v1/dags/hello_airflow - Update DAG
[2026-03-24 10:25:00,150] {dag.py:500} INFO - DAG hello_airflow paused = false
```
**Meaning:** ✅ You toggled the DAG ON/OFF  
**Action:** Scheduler will now (or stop) creating runs

---

## DAG Processor Logs (docker compose logs -f airflow-dag-processor)

### What it tells you
The DAG processor reads and validates DAG files.

### Common Log Patterns

#### Pattern 1: Parsing DAG
```
[2026-03-24 10:25:00,456] {dag_processor.py:234} INFO - Unparseable file /opt/airflow/dags/hello_airflow.py. File has no DAG instances.
```
**Meaning:** ❌ Your DAG file has syntax errors or no @dag decorator  
**Action:** Check your .py file for Python syntax errors or missing `@dag()`

#### Pattern 2: DAG Parsed Successfully
```
[2026-03-24 10:25:00,456] {dag_processor.py:300} INFO - Parsed /opt/airflow/dags/hello_airflow.py and found 1 DAG(s)
```
**Meaning:** ✅ Your DAG file is valid  
**Action:** None, scheduler will use it

---

## PostgreSQL Logs (docker compose logs postgres)

### What it tells you
The metadata database.

### Common Log Patterns

#### Pattern 1: Database Starting
```
2026-03-24 10:20:00.100 UTC [1] LOG:  starting PostgreSQL 16.0
2026-03-24 10:20:00.200 UTC [1] LOG:  database system is ready to accept connections
```
**Meaning:** ✅ Database is available  
**Action:** Airflow can store state

#### Pattern 2: Concurrent Connections (Normal)
```
2026-03-24 10:25:00.100 UTC [456] LOG:  connection authorized: user=airflow database=airflow
2026-03-24 10:25:00.150 UTC [457] LOG:  connection authorized: user=airflow database=airflow
```
**Meaning:** ✅ Scheduler, executor, and API server are all talking to DB  
**Action:** This is normal operation

---

## Quick Log Checklist While Running

### Before You Trigger a DAG:
```
✅ Scheduler logs show "DAG hello_airflow parsed in X seconds"
✅ DAG toggle is ON (green)
✅ API server is running and healthy
```

### While Trigger is Processing (0-5 seconds):
```
✅ Scheduler logs show "Scheduling DAG run..."
✅ Scheduler logs show "Task scheduled to <LocalExecutor>"
✅ UI shows run appears with RUNNING state
```

### During Task Execution (5-10 seconds):
```
✅ Task logs start appearing
✅ Your print() statements visible
✅ Task status changes QUEUED → RUNNING → SUCCESS (green)
```

### After Completion:
```
✅ All tasks green in Graph View
✅ Table View shows the run as "success"
✅ Scheduler logs show "Task instance state = success"
```

### If Something Fails:
```
❌ Check task logs for exception
❌ Look for red boxes in Graph View
❌ Read traceback to find line in your code
❌ Fix issue and trigger again
```

---

## Where to Find Each Log

| Component | Command | Use Case |
|-----------|---------|----------|
| Scheduler | `docker compose logs -f airflow-scheduler` | Understand why tasks aren't running |
| Task Execution | UI → DAG → Task → Logs | Debug task logic |
| API Server | `docker compose logs -f airflow-api-server` | Debug UI issues, trigger problems |
| DAG Processor | `docker compose logs -f airflow-dag-processor` | Understand DAG parsing errors |
| All Services | `docker compose logs -f` | See everything happening |
| Database | `docker compose logs postgres` | Rarely needed, only if DB issues |

---

## Log Filtering Tips

### Filter Just Errors:
```powershell
docker compose logs -f airflow-scheduler | Select-String -Pattern "ERROR|WARN"
```

### Filter Just DAG Processing:
```powershell
docker compose logs -f airflow-scheduler | Select-String -Pattern "Parsing|parsed"
```

### Filter Just Task Scheduling:
```powershell
docker compose logs -f airflow-scheduler | Select-String -Pattern "Scheduling|scheduled"
```

### Filter for Specific DAG:
```powershell
docker compose logs -f airflow-scheduler | Select-String -Pattern "hello_airflow"
```

### Filter for Specific Task:
```powershell
docker compose logs -f airflow-scheduler | Select-String -Pattern "say_hello"
```

### Get Last N Lines:
```powershell
docker compose logs -n 50 airflow-scheduler  # Show last 50 lines
```

---

## Expected Log Timeline

Here's what you should see from trigger-to-success:

```
[T+0s]   UI: Click "Trigger DAG"
         ↓
[T+0.5s] API: POST /api/v1/dags/hello_airflow/dagRuns
         ↓
[T+1s]   Scheduler: "Scheduling DAG run for dag_id=hello_airflow"
         Scheduler: "Task say_hello scheduled to <LocalExecutor>"
         ↓
[T+2s]   Scheduler: "Task say_what_i_learned scheduled to <LocalExecutor>"
         UI: Tasks show SCHEDULED status
         ↓
[T+3s]   Task: "Starting Task Execution (say_hello)"
         ↓
[T+3.5s] Task: "Hello from Airflow"  (your code output)
         Task: "Task exited with return value b'Hello from...'"
         ↓
[T+4s]   Scheduler: "Task instance state = success"
         UI: say_hello shows green with 0.45s duration
         ↓
[T+5s]   Task: "Starting Task Execution (say_what_i_learned)"
         Task: "Message from upstream task: Hello from Airflow"
         Task: "You just executed your first TaskFlow DAG."
         ↓
[T+5.5s] Scheduler: "Task instance state = success"
         UI: say_what_i_learned shows green with 0.32s duration
         ↓
[T+6s]   DAG Run state changes to SUCCESS
         UI: Both tasks green, DAG marked complete
```

**Total: About 6 seconds from trigger to completion!**

---

## Common Log Issues & Solutions

| Log Message | Problem | Solution |
|-------------|---------|----------|
| "Dag paused = true" | DAG toggle is OFF | Click toggle to ON in UI |
| "File has no DAG instances" | Syntax error or missing @dag | Check Python syntax, add @dag() decorator |
| "Task instance state = failed" | Task exception | Read full traceback in task logs |
| "No Log Found" | Task still running | Wait 10 seconds, refresh UI |
| "UPSTREAM_FAILED" | Previous task failed | Fix upstream task, re-run |
| "Auth token" errors | JWT mismatch | This is pre-configured, restart with `docker compose restart` |

