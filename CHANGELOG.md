# Changelog

## Unreleased: fixes of the review of 12/2026 (branch `fix/review-findings`)

Merge before mupif's branch of the same name; it works with older mupif versions too.

- **Strict models are strict.** `StrictBase` refuses unknown keys (a second `model_config` assignment had dropped `extra='forbid'`, so every model accepted any key): a misspelt EDMMapping key (`createfrom`) no longer turns an output root into an input root. The models mirroring mupif's metadata (IO items, models of a workflow) keep and store keys mupif adds. **Before deploying**, run `python -m mupifDB.dbcheck <mongodb URI> <database>` on a copy of the database: it lists documents with keys the models do not declare (they could not be read any more: requests reading them answer 500). The API also runs this check when it starts, in the background, and logs every problem as an error; it starts anyway (`MUPIFDB_STARTUP_DBCHECK=0` turns the check off).
- **Inputs from the twin arrive in the declared unit**: a value of 2500 mm read by an input in `m` reaches the workflow as 2.5 m; a unit of another dimension fails the execution before the workflow starts. Inputs without `Units` keep the unit of the schema.
- **Timeout**: a workflow declaring only `Execution.Timeout` (as mupif's schema documented) gets that timeout; `Timeout` wins.
- A workflow whose mapping to the twin breaks a rule is refused at upload (with mupif's branch, which validates the rules).
- Model packages with members in `.pixi`, `.apptainer`, caches or version control directories are refused at publishing: execution servers ran a published `.apptainer/image.sif` instead of the verified image.
- Live log records are rebuilt from dictionaries, never unpickled.

## Unreleased: workflow scheduler refactoring

### Phase 5: several schedulers

See "Several schedulers" in `doc/source/scheduler.md`. Upgrade: stop the old scheduler, deploy REST API, web interface and schedulers together (old and new schedulers must not run together).

- **Several schedulers can run at once** (redundancy). Executions are taken under leases: an atomic claim records the scheduler, a lease number and an expiry (database time); the scheduler renews its leases with its heartbeat (`renew_interval`). Executions of a scheduler which died are taken over by another one once their lease and its heartbeat expired (`lease_seconds`, 600 s); a scheduler restarted with the same `scheduler_id` (default now: the host name) takes them back at once.
- **Fencing.** Writes to a leased execution must name the current lease (header `X-MupifDB-Lease`), also those of the workflow (`MUPIFDB_LEASE`) and its EDM writes; stale ones are refused (409). A scheduler which lost a lease stops the workflow without writing anything. No scheduler stops its workflows because of an outage; an outage does not make executions run again (takeover only after a whole lease period of contact).
- **Retry delays are stored with the execution** (`NotBefore`/`Deferrals`): all schedulers respect them, restarts keep them. A run finding no free model-server slot no longer uses up an attempt. Returning an execution to `Created` and failing it for an unknown profile happen once (claimed first), with one notification.
- Admission counts the in-flight executions of all schedulers.
- Each attempt creates its own EDM output objects; those of an earlier attempt are marked orphaned.
- The execution script retries REST requests during a REST API outage, until the API answers (the scheduler stops it if its lease was taken over or its run time is exceeded); the scheduler retries storing the outcome of a run the same way.
- New REST endpoints (scheduler accounts: admin or `MUPIFDB_SCHEDULER_ACCOUNTS`): `executions/{uid}/claim`, `transition`, `defer`, `executions/leases/takeover`, `takeover-own`, `schedulers/{sid}/acquire`, `heartbeat`, `release`, `GET schedulers`; `GET executions?ready=true`. `set_param` refuses the lease fields, `Status=Scheduled` and status changes of a leased execution; `schedule` refuses `Scheduled`/`Running` executions.
- The scheduler monitor registers as `mupif.scheduler.<scheduler_id>`; `/status` and `/scheduler_statistics` add up the live schedulers (registry `Schedulers`) instead of reading a pidfile and the single `Stat` document.
- New record fields: `SchedulerID`, `LeaseEpoch`, `LeaseExpires`, `LeaseInstance`, `NotBefore`, `Deferrals`; new collection `Schedulers`.

### Phase 4: several model servers per model, execution profiles

Needs mupif with `mupif.modelplacement` (mupif branch `feature/execution-profiles`). See "Model servers, instances and execution profiles" in `doc/source/scheduler.md`.

- **Instances of a model server share the load.** A second model server registered under the same name no longer replaces the first: it registers as `<name>~<instance>`. A workflow model may run on any instance, and also, when it gives `ModelID`, on model servers of the same model under other names.
- **Least loaded first.** The workflow allocates each model on the compatible server with a free slot and the lowest load, and tries the next one if a server refuses. The scheduler admits executions by the free slots of all compatible servers together.
- **Execution profiles** (`ExecutionProfiles` of the workflow metadata) are supported again. An execution selects one by `ExecutionProfileIndex` (`POST /executions/create`; default `-1`: no requirements). A profile restricts the model servers by required tags and prefers some by optional tags. An execution asking for a profile its workflow does not have fails with a log saying why. Workflows are stored with their profiles; workflows registered before have none until they are uploaded again.
- **The model servers used are shown**: in the execution log, in the new `ModelServers` field of the execution record, in the scheduler log, and in the statistics (`lastJobs`, new `modelServerJobs`: running executions per model server).
- Leftover model-server jobs are looked for on the servers the execution used, and on the servers compatible with its templates.
- **`Instantiate: false` is honoured** (with the mupif branch): such a model is a template that the workflow allocates itself later. Before, mupif ignored the flag and the template held a model-server slot for the whole run. The scheduler counts no slot for templates at admission; it only checks that a compatible server is reachable.
- **Crashed model servers leave the nameserver.** The scheduler removes a model server that stayed unreachable for `stale_server_timeout` (300 s). It reports an unreachable server once instead of every pass. Model servers (mupif) also remove dead entries of their name when they start, and register again if their entry disappears.
- The scheduler counts executions whose models are not allocated yet, so it no longer starts more than the model servers can take (seen as executions requeued out of order). An execution started again is listed once in the statistics.
- New record fields: `Workflow.ExecutionProfiles`, `Workflow.Models[].ModelID`, `WorkflowExecution.ExecutionProfileIndex`, `WorkflowExecution.ModelServers`. These keys used to be dropped silently, because the record models do not forbid unknown keys.

### Phase 2: restructured scheduler

The scheduler is now the package `mupifDB/scheduler/` (configuration, core, database backend, runner, staging, resources, statistics); `mupifDB/workflowscheduler.py` remains the entry point. Behaviour changes for users and operators:

- **One process, job threads.** The scheduler is a single process (31 before): executions run in threads, each starting its workflow as a subprocess in its own process group. It takes at most `max_jobs` executions at a time, instead of queueing up to 300 behind its workers.
- **Configuration by environment variables** `MUPIFDB_SCHEDULER_*` (`python -m mupifDB.scheduler --print-config` lists them). Defaults keep the former behaviour.
- **Orderly shutdown.** SIGTERM stops the running workflows (they terminate their models) and returns their executions to `Pending`; they run again after the restart. The default shutdown fits supervisor's 10 s stop timeout (`drain_timeout`, `kill_grace`). If the scheduler is killed, its workflows end too and are run again after the restart.
- **Drain mode** for maintenance (`kill -USR1`, or `setDrain()` over Pyro from the scheduler's host): no new executions, running ones finish.
- **Workflow timeout.** The `Timeout` of the workflow metadata is stored with the workflow (new field of the workflow record) and enforced; `default_job_timeout` applies to workflows without one.
- **Missing compulsory inputs** fail an execution before it starts, with a log saying why.
- **Retries with a growing delay** after transient failures (10 s doubling up to 10 min): an unreachable model server no longer exhausts the attempts of its executions within minutes.
- **Leftover model-server jobs** of a workflow that died (killed, timed out) are terminated by the scheduler, so model-server slots are not lost.
- The **execution log is stored before the final status** is set: the execution script no longer sets statuses itself under the scheduler (`--standalone` keeps that for manual runs).
- **Workflow packages are cached** (`cache_max_bytes`, 1 GiB); a package is downloaded once however many executions use it. Packages are checked when staged (module present, no unsafe archive paths).
- Optional: working directories of failed executions kept for debugging (`keep_failed_workdirs`); log records tagged with the execution ID; owner notifications sent in the background (SMTP connection with a timeout).
- Pyro: only `getStatistics()`, `stop()` and `setDrain()` are exposed, and the last two only to callers on the scheduler's host (`stop()` was callable by anyone). `getStatistics()` additionally reports `draining`.
- Fixed: the REST client misread the file name of every download from `Content-Disposition`; the statistics file is written atomically.

Recommended together with the mupif branch `feature/scheduler-refactor` (commit "meta: merge metadata recursively"). Without it, workflows lose their `Execution` metadata (ID, log URI, ...) in `initialize()`, so model output does not reach the execution's live log. The scheduler itself works with either mupif version.

Development: unit tests moved to `mupifDB/scheduler/tests/` (106 tests, no services needed); API reference `doc/source/scheduler-api.rst` (sphinx autodoc enabled).

### Phase 1: scheduler bug fixes

Behaviour changes visible to users and operators:

- Executions are started **oldest submitted first** (they used to start newest first). `GET /executions` has a new optional `sort` parameter (`CreatedDate`, `SubmittedDate`, descending with a leading `-`; default `-CreatedDate` as before).
- An execution whose model server has **no free slot** when the workflow starts goes back to `Pending` and is retried. It used to be marked `Failed`: the model server's exception could not be transferred by Pyro, so the check never matched.
- A workflow process **killed by a signal** (OOM killer, manual kill) or crashing ends as `Failed`. It used to stay `Running` forever.
- Executions left `Scheduled` or `Running` by a **crashed or killed scheduler** are run again after it restarts, unless their workflow process is still running. `Scheduled` executions used to stay there forever when resources were busy at startup, and `Running` ones were never recovered.
- A worker error before the workflow process starts (e.g. REST API unreachable) returns the execution to `Pending` instead of leaving it `Scheduled`.
- The scheduler no longer sleeps 2 s per pending execution. It reads the free slots of each model server once per iteration and starts no more executions than they can serve. **Waiting for a busy model server no longer uses up attempts**; only unreachable model servers count towards the limit of 12 attempts (after which the execution returns to `Created`).
- One failed REST call no longer stops the scheduler: the main loop logs it and continues. The REST client logs in again when the API rejects its access token (e.g. after the API restarted with a new key) instead of failing until the token expires.
- Statistics: `scheduledTasks` counts executions queued in the scheduler (not the database backlog), the hourly "pooled" history no longer re-counts the backlog every iteration, requeued executions are not counted as failed, and the totals are kept across restarts.
- The workflow log is no longer repeated line by line in the scheduler's own log (it is stored with the execution as before).
- `SchedulerMonitor.stop()` stops the scheduler (it did nothing).
- Importing `mupifDB.workflowscheduler` has no side effects (it used to sleep 5 s and connect to the nameserver).

Development and testing:

- `tools/scheduler_smoketest.py` and the Makefile targets `modelserver13`, `smoketest`, `lint-docs`: end-to-end test against a local deployment with the model server of mupif example 13. `make run` works without `mongosh` (`tools/mongo_replset_init.py`), and `MONGOD`, `PYTHON` and `API_CREDENTIALS_FILE` can be overridden.
- Unit tests `mupifDB/test_scheduler_unit.py` and `mupifDB/test_client_auth.py`. The integration test `mupifDB/test_scheduler.py` runs again (authenticated fixtures, correct start pattern).
- REST client: `setAPICredentials()` sets the account after import.
- Documentation: new page `doc/source/scheduler.md`; smoke-test results before and after in `doc/source/scheduler-smoketest-results.md`.
