# hasql-pool

Provides a connection pool implementation with monitoring capabilities.

## Modules

- Hasql.Pool — core pool state, acquire, use, release, UsageError.
- Hasql.Pool.Config (Config/{Config,Setting,Defaults}) — pool size, timeouts, connection settings, observer callback.
- Hasql.Pool.Observation — lifecycle/wait/request events for metrics & logging.


## Background reaper thread

- `acquire` forks a manager thread (1s tick) that flushes `poolConnectionQueue`, closes entries past `agingTimeout` (max lifetime) or `idlenessTimeout`, and returns live ones. (Both timeouts are also checked lazily on checkout.)
- Sync exceptions in `Connection.release` or the observer are caught so the reaper loop doesn't die; async exceptions still terminate it.
- Stopped automatically via `poolReaperRef` when the `Pool` is garbage-collected.

## Connection lifecycle

- Acquisition:
    - We use `bracket` and a `Slot`.  In this way acquisition and cleanup are masked for async exceptions.
    - `acquireSlot` tracks `ConnectionWaitCompletedStatus` only when there is pool contention, this makes the metric more relevant and cheaper to collect since it involves a timer.
- Execution:
    - We observe a `PoolRequestFullfilled` as soon as execution starts so we keep proper count of all threads waiting on acquisition. `runSessionOnSlot` is the main happy path.
    - `Session.ClientError` (query or pipeline) and any thrown exception close the connection and free its capacity; other SessionErrors (e.g. SQL/server errors) return the connection to the pool.
- Release:
    - `slotRelease` defaults to `CloseConnection Nothing`, so if an async exception aborts a session before completion, the connection is safely closed rather than returned in an unknown state.
    - `poolReuseVar :: TVar (TVar Bool)` tracks connection generations. `release` flips the current generation to `False`, installs a fresh `TVar True`, and closes idle connections.

### Acquisition flowchart

```mermaid
flowchart TD
  Use([usePool: SQL.use]) --> Req["`PoolRequest **pgrst_db_pool_waiting** + 1`"]
  Req --> Avail{"tryAvailableConnection connection in queue?"}

  Avail -->|Yes| Expired{"useAvailableConnection entryIsAged or entryIsIdle?"}
  Expired -->|No| Slot([to Execution: slot])
  Expired -->|Yes| CloseOld["`Connection.release Terminated (Aging / Idleness)
  **pgrst_db_pool_available** - 1`"] --> New

  Avail -->|No| Cap{"tryNewConnection capacity > 0?"}
  Cap -->|"Yes: capacity - 1"| New{"acquireNewConnection connected?"}
  New -->|Yes| Est["`ReadyForUse (Established)
  **pgrst_db_pool_available** + 1`"] --> Slot
  New -->|No| ConnErr["`capacity + 1
  Terminated (NetworkError) ConnectionUsageError`"] --> Err([to Execution: error])

  Cap -->|No| Wait{"acquireSlot slot freed before timeout?"}
  Wait -->|"`Yes: WaitCompleted observe **pgrst_db_pool_wait_time_seconds**`"| Avail
  Wait -->|"`No: WaitCompleted
  observe **pgrst_db_pool_wait_time_seconds**`"| Timeout[AcquisitionTimeoutUsageError] --> Err
```

### Execution flowchart

```mermaid
flowchart TD
  Err([from Acquisition: error]) --> FulE["`PoolRequestFullfilled: **pgrst_db_pool_waiting** - 1`"]
  FulE --> IsTO{"usePool: AcquisitionTimeoutUsageError?"}
  IsTO -->|Yes| TO["`**pgrst_db_pool_timeouts_total** + 1`"] --> RetErr([return Left UsageError])
  IsTO -->|No| RetErr

  Slot([from Acquisition: slot]) --> Ful["`PoolRequestFullfilled: **pgrst_db_pool_waiting** - 1`"]
  Ful --> InUse["`InUse: **pgrst_db_pool_available** - 1`"]
  InUse --> Threw{"runSessionOnSlot: Session.run threw?"}
  Threw -->|"Yes, incl. async"| Exc["markSlot CloseConnection (SessionException), rethrow"] --> Close([to Release: close])
  Threw -->|No| IsLeft{"Session.run returned Left?"}
  IsLeft -->|No| Ok["markSlot ReturnConnection (SessionSucceeded)"] --> Return([to Release: return])
  IsLeft -->|Yes| IsClient{"ClientError?"}
  IsClient -->|Yes| Net["markSlot CloseConnection (NetworkError)"] --> Close
  IsClient -->|No| Fail["markSlot ReturnConnection (SessionFailed)"] --> Return

  Ful -.->|exception before Session.run| Unmarked([to Release: close, default CloseConnection Nothing])
  InUse -.-> Unmarked
```

### Release flowchart

```mermaid
flowchart TD
  Return([from Execution: return]) --> RS{"releaseSlot: slotReuse still True?"}
  RS -->|Yes| Q["`unGetTQueue, ReadyForUse: **pgrst_db_pool_available** + 1`"]
  RS -->|"No: release ran meanwhile"| C1["Connection.release, capacity + 1, Terminated (Release)"]
  Close([from Execution: close]) --> C2["Connection.release, capacity + 1, Terminated (reason or Release)"]
```
