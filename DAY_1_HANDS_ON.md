# Day 1 Hands-On Exercise - Run & Observe Your First DAG

This guide walks you through actually running your DAGs and observing all components in action.

---

## Exercise 1: Observe the Full Lifecycle (20 minutes)

### Part A: Start Airflow & Watch Scheduler (5 minutes)

**Terminal 1 - Start Airflow:**
```powershell
cd c:\codes\airflow_demo
.\\.venv\\Scripts\\Activate.ps1
docker compose up -d
```

Wait for output:
```
airflow-init exited with code 0
airflow-scheduler started
airflow-dag-processor started
airflow-api-server started
```

**Terminal 2 - Watch Scheduler Logs:**
```powershell
cd c:\codes\airflow_demo
docker compose logs -f airflow-scheduler 2>&1 | Select-String -Pattern "Parsing|Scheduling|Submitting|DAG"
```

**What to expect:**
```
INFO - Parsing DAG file /opt/airflow/dags/hello_airflow.py
INFO - DAG hello_airflow parsed in 0.45 seconds
INFO - Parsing DAG file /opt/airflow/dags/learning_pipeline.py
INFO - DAG learning_pipeline parsed in 0.38 seconds
```

This means:
- ✅ Scheduler is reading your DAG files
- ✅ It understands the task dependencies
- ✅ Ready to schedule runs

---

### Part B: Open Airflow UI & Enable DAG (2 minutes)

1. Go to **http://localhost:8080**
2. Login: `admin` / `admin`
3. You'll see:
   - `hello_airflow` (daily schedule)
   - `learning_pipeline` (every 15 minutes)
   - `new_dag` (past runs visible)

4. Find `hello_airflow` card
5. Toggle the **ON/OFF switch** to **ON**

**What this does:**
- Enables the DAG in the scheduler
- Scheduler can now create runs (was previously paused)
- You'll see in logs: "Dag paused set to true" → "Dag paused set to false"

---

### Part C: Trigger a Manual Run (3 minutes)

1. Click on `hello_airflow` DAG name
2. You're now on the DAG detail page
3. Click **Trigger DAG** button (top right, play icon)
4. Keep default config, click **Trigger**

**Wait 5 seconds**, then you should see:

- **Left sidebar:** A new run appears (says "manual__2026-03-24T...")
- **Status indicator:** Initially shows "RUNNING" (light blue)

**Watch Terminal 2 (Scheduler logs):**
```
INFO - Submitting 2 tasks for DAG hello_airflow
INFO - [DAG hello_airflow] Task say_hello scheduled to <LocalExecutor>, queue=default
INFO - [DAG hello_airflow] Task say_what_i_learned scheduled to <LocalExecutor>, queue=default
```

Task progression: SCHEDULED → QUEUED → RUNNING → SUCCESS

---

### Part D: View the Task Graph (3 minutes)

1. **Still on the hello_airflow page**, click **Graph View** tab
2. You should see:
   ```
   ┌──────────┐     ┌──────────────────────────┐
   │say_hello │────▶│ say_what_i_learned      │
   └──────────┘     └──────────────────────────┘
    SUCCESS          SUCCESS
    0.34s            0.12s
   ```

3. **Green boxes** = tasks succeeded
4. Click on `say_hello` box

---

### Part E: Read Task Logs (5 minutes)

**After clicking say_hello task:**

1. A right-side panel opens showing task details
2. Click **Logs** tab
3. You see the actual output:

```
[2026-03-24 10:25:00,123] {taskinstance.py:1234} INFO - Starting Task Execution
[2026-03-24 10:25:00,234] {python.py:500} INFO - Running task say_hello
[2026-03-24 10:25:00,300] {python.py:510} INFO - Task exited with return value b'Hello from Airflow'
[2026-03-24 10:25:00,456] {taskinstance.py:1998} INFO - Task instance state = success
```

**Key lines explained:**
- "Starting Task Execution" = LocalExecutor is running your Python function
- "Task exited with return value b'Hello from Airflow'" = Your function returned successfully
- "state = success" = Task completed without errors

**Now click say_what_i_learned task:**

You'll see:
```
Message from upstream task: Hello from Airflow
You just executed your first TaskFlow DAG.
[2026-03-24 10:25:00,500] {taskinstance.py:1998} INFO - Task instance state = success
```

**Notice:** The message includes the output from `say_hello()`—that's **XCom** (cross-communication between tasks)!

---

## Exercise 2: Understand Data Passing (XCom) (15 minutes)

The `learning_pipeline` DAG shows data transformation. Let's trigger it:

### Part A: Trigger learning_pipeline

1. Go back to DAGs list
2. Find and click `learning_pipeline`
3. Toggle **ON**
4. Click **Trigger DAG**

Wait 5 seconds for it to complete.

---

### Part B: Examine the Transformation

Click **Graph View**, then click each task in order:

**Task: extract**
- Logs:
  ```
  [2026-03-24 10:35:00,100] {taskinstance.py:1998} INFO - Task exited with return value b'{"name":"airflow","level":"beginner"}'
  ```
- **This is the output:** `{"name":"airflow","level":"beginner"}`

**Task: transform**
- Logs:
  ```
  [2026-03-24 10:35:00,200] {taskinstance.py:1998} INFO - Task exited with return value b'{"name":"AIRFLOW","level":"BEGINNER","status":"IN_PROGRESS"}'
  ```
- **Notice:** 
  - "airflow" → "AIRFLOW" (uppercased)
  - "level":"beginner" → "level":"BEGINNER" (uppercased)
  - Added new field: "status":"IN_PROGRESS"

**Task: load**
- Logs:
  ```
  Loaded record: {'name': 'AIRFLOW', 'level': 'BEGINNER', 'status': 'IN_PROGRESS'}
  [2026-03-24 10:35:00,300] {taskinstance.py:1998} INFO - Task instance state = success
  ```
- **This received and printed** the transformed data!

---

### Part C: Check XCom Storage (Optional Advanced)

Airflow stores intermediate data in **XCom** (cross-communication):

1. Go to **Admin** menu (top right)
2. Click **XCom**
3. Search for `dag_id="learning_pipeline"`
4. You'll see rows like:
   ```
   Key: return_value
   Value: {"name":"AIRFLOW","level":"BEGINNER","status":"IN_PROGRESS"}
   Task ID: transform
   Execution Date: 2026-03-24T10:35:00
   ```

**This is how tasks share data!**

---

## Exercise 3: Understand Scheduling (10 minutes)

### Part A: Check Schedule Behavior

Your DAGs have different schedules:
- `hello_airflow`: `schedule="@daily"` → runs once per **24 hours**
- `learning_pipeline`: `schedule="*/15 * * * *"` → runs every **15 minutes**

Let's observe:

**Check Scheduled Runs (not manual):**

1. Go to `hello_airflow` DAG
2. Click **Calendar View** (or look at left sidebar runs list)
3. Find runs labeled **scheduled__** (not manual__)

Example run IDs you might see:
```
scheduled__2026-03-22T000000+0000  ← Ran at 00:00 on March 22
scheduled__2026-03-23T000000+0000  ← Ran at 00:00 on March 23
manual__2026-03-24T100000...       ← Your manual trigger just now
```

**Why scheduled runs are older:**
- You set `catchup=False` in the DAG
- So it only creates new runs for dates AFTER you enable it
- Past dates don't get backfilled

**For learning_pipeline** (every 15 min):
Look at its runs—you'll see many `scheduled__` runs from the past 24 hours!

### Part B: Understand Initial Schedule (on first enable)

When you first toggled `hello_airflow` ON:
- Scheduler noted the start_date and schedule
- Checked: "Is now past the start_date?" → Yes
- Created its first run for today at midnight (or next scheduled time)

**This is why you see scheduled__ runs even though you just enabled the DAG!**

---

## Exercise 4: Check Metadata Database State (10 minutes)

### Part A: Via UI - Table View

1. Go to `hello_airflow` DAG
2. Click **Table View** tab
3. You'll see a grid:

```
Run ID                          | State   | Start Date           | End Date             | Duration
manual__2026-03-24T101500...    | success | 2026-03-24 10:15... | 2026-03-24 10:15... | 0h 0m 46s
scheduled__2026-03-23T000000... | success | 2026-03-23 00:00... | 2026-03-23 00:00... | 0h 0m 52s
```

**This data is stored in PostgreSQL:**
- DAG run metadata
- Task instance states
- Start/end times
- Duration calculations

### Part B: Check Via Docker (Advanced)

In a terminal, you can query PostgreSQL directly:

```powershell
docker compose exec postgres psql -U airflow -d airflow -c "SELECT dag_id, state, COUNT(*) as count FROM dag_run GROUP BY dag_id, state;"
```

**Expected output:**
```
 dag_id             | state   | count
────────────────────┼─────────┼───────
 hello_airflow      | success | 3
 learning_pipeline  | success | 12
 new_dag            | success | 1
(3 rows)
```

This shows:
- 3 successful hello_airflow runs
- 12 successful learning_pipeline runs (every 15 min = lots!)
- 1 successful new_dag run

---

## Exercise 5: Understand Task Instance States (10 minutes)

### Part A: Create a Task Failure (On Purpose!)

Let's modify a DAG to fail, so you can see failure states.

Edit your `hello_airflow.py`:

```python
@task
def say_hello() -> str:
    # Failure on purpose
    raise Exception("Intentional error for learning")
    return "Hello from Airflow"
```

Save the file.

### Part B: Wait for Scheduler to Re-parse

Watch Terminal 2 (scheduler logs):
```
INFO - Parsing DAG file /opt/airflow/dags/hello_airflow.py
INFO - DAG hello_airflow parsed in 0.45 seconds
```

Usually takes 5-10 seconds.

### Part C: Trigger a Manual Run

1. Refresh the UI
2. Click **Trigger DAG**
3. Watch the run status

Within 5 seconds:
- `say_hello` task shows **FAILED** (red box)
- `say_what_i_learned` task shows **UPSTREAM_FAILED** (gray box, skipped)

### Part D: Check Task Logs When Failed

Click the red `say_hello` task, then **Logs**:

```
[2026-03-24 10:45:00,100] {taskinstance.py:1234} ERROR - Task failed with exception:
Traceback (most recent call last):
  File "/opt/airflow/models/taskinstance.py", line 1234, in _execute_task
    result = self.execute()
  File ...
Exception: Intentional error for learning

[2026-03-24 10:45:00,200] {taskinstance.py:1345} ERROR - Task instance state = failed
```

**Key observations:**
- ❌ Exception clearly shown
- 🔴 State = failed
- ⏸️ Downstream tasks don't run (UPSTREAM_FAILED)

### Part E: Revert the Change

Open `hello_airflow.py` and fix it back:

```python
@task
def say_hello() -> str:
    return "Hello from Airflow"
```

Trigger another run to verify it succeeds again.

---

## Key Observables in Each Component

| Component | How to Observe | Expected Behavior |
|-----------|----------------|-------------------|
| **Scheduler** | `docker compose logs -f airflow-scheduler` | Logs show "Parsing DAG", "Scheduling run", "Submitting" |
| **LocalExecutor** | Task status in UI (RUNNING → SUCCESS) | No direct logs; tasks run on main machine |
| **Task Execution** | UI → Task → Logs | Python print() output + Airflow framework logs |
| **Metadata DB** | UI Table View or Admin → XCom | All state, timestamps, data stored |
| **XCom** | Admin → XCom | See data passed between tasks |
| **DAG Run State** | Left sidebar or Table View | RUNNING, SUCCESS, FAILED, SKIPPED, etc. |
| **Task Instance State** | Graph View task colors | Green=success, Red=failed, Gray=skipped |

---

## Troubleshooting

**Q: I don't see my newly triggered run in the UI**
A: Refresh the page (Ctrl+R). Give it 5-10 seconds for executor to process.

**Q: Scheduler logs show "Dag paused = true" but I toggled it ON**
A: UI took a moment to update. Toggle OFF/ON again.

**Q: Logs are empty or say "Log location not found"**
A: Task might still be running. Wait 10 seconds and refresh.

**Q: Can I see what TaskFlow Python code is actually doing?**
A: Yes! Check the task source tab (click task, look for "Source" or "Code" button).

**Q: How do I stop the running tasks?**
A: Click task → **Clear** button (or right-click). Marks as skipped.

---

## Summary of Day 1 Deliverables

✅ Saw DAG files parsed by scheduler  
✅ Triggered a manual DAG run  
✅ Observed tasks running via Graph View  
✅ Read task output logs  
✅ Understood data passing via XCom  
✅ Checked metadata DB state via Table View  
✅ Created an intentional failure to understand error handling  
✅ Watched all components (Scheduler, Executor, Metadata DB) interact

**Next day (Day 2):** You'll modify the schedule and see catchup behavior!
