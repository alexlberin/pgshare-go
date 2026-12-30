# How `pgshare` Works

<br>

This guide explains package roles, the lock-free atomic pool, the `64-shard` server, transaction pinning, memory use, and clean drain shutdown.


## Package Roles

<br>

| Package | Role |
| --- | --- |
| `cmd/pgshare` | Loads config, starts optional `pprof`, warms up the pool, and handles OS signals. |
| `internal/config` | Parses defaults, env vars, and CLI flags. Enforces `MaxPoolSize = 10000`. |
| `internal/pgwire` | Pools `2 KiB` read/write buffers via `sync.Pool`. Relays batches with `0` heap allocs. |
| `internal/pool` | Manages `MaxSize` atomic slots using `CAS`, `LIFO` reuse, and an `O(1)` `FIFO` queue. |
| `internal/server` | Tracks clients in `64` shards, greets locally, relays queries, and drains safely. |


## Query Hot Path

<br>

Queries lock zero global mutexes. Each `clientState` stores its idle flag and backend pointer as atomics. `ForwardResponse` scans buffered frames in memory and writes each contiguous batch in one syscall.

```mermaid
flowchart TD
    A["Client sends Query 'Q'"] --> B["ReadPacketReuse (single Peek, 0 allocs up to 2 KiB)"]
    B --> C{"Backend pinned?"}
    C -- No --> D["pool.Borrow(ctx) (lock-free CAS on idle slot)"]
    C -- Yes --> E["Reuse pinned backend"]
    D --> F["Write 'Q' and Flush to backend"]
    E --> F
    F --> G["ForwardResponse scans batch until 'Z'"]
    G --> H{"ReadyForQuery 'Z' status"}
    H -- "'I' (Idle)" --> I["pool.Return(backend) (lock-free CAS)"]
    H -- "'T' or 'E'" --> J["Keep backend pinned to client"]
    H -- "COPY or invalid 'Z'" --> K["Send FATAL and pool.Discard(backend)"]
```

## Lock-Free Atomic Slot Pool

<br>

Each pool slot sits in one `64-byte` cache line (`state atomic.Uint32`, `conn atomic.Pointer`, `48-byte` padding). That padding stops CPU `false sharing` across cores. Only `Compare-And-Swap (CAS)` runs on the fast path.

```mermaid
flowchart TD
    A["Borrow(ctx)"] --> B{"ctx done or pool closed?"}
    B -- Yes --> C["Return error immediately"]
    B -- No --> D{"waitersCount == 0?"}
    D -- Yes --> E["Single-pass scan: CAS idle or empty slot"]
    E -- Claimed --> F["Return conn or dial backend (0 locks)"]
    E -- Full --> G["Enqueue in O(1) doubly-linked FIFO list"]
    D -- No --> G
    G --> H["Dekker post-enqueue slot re-check"]
    H -- Claimed --> I["Unlink waiter in O(1) and return"]
    H -- Full --> J["Wait on w.ch, pooled timer, or ctx.Done()"]
```

| Operation | Slot State Transition | Lock Used | Correctness Guarantee |
| --- | --- | --- | --- |
| Warm-up (`pool.New`) | `slotDialing` → `slotIdle` | none | Fails fast on bad auth; captures `'S'` params. |
| `Borrow` (fast path) | `slotIdle` → `slotInUse` | none | Rejects dirty idle backends (`Buffered() > 0`). |
| `Borrow` (scale-up) | `slotEmpty` → `slotDialing` | none | Hard cap: `len(slots) == MaxSize`. |
| `Return` (no waiter) | `slotInUse` → `slotReturning` → `slotIdle` | none | `Dekker` store-load checks prevent lost wakeups. |
| `Return` (with waiter) | `slotInUse` → `slotReturning` → `slotInUse` | `waitMu` | Direct `FIFO` handoff to oldest waiter. |
| `Discard` | `slotInUse` → `slotReturning` → `slotEmpty` | none (unless waiter) | Closes socket *before* releasing slot. |
| `Close` | `slotIdle`/`slotEmpty` → `slotClosed` | `waitMu` (waiters only) | Cancels in-flight dials via `closedCh`. |

The waiter queue uses an `intrusive doubly-linked list` (`prev`/`next` pointers inside `borrowWaiter`). Enqueue, pop, and timeout removal all run in `O(1)` time. That prevents mutex freezes during mass timeout storms. Pools with `MaxSize <= 32` scan slots directly with zero locks; larger pools use a `sync.RWMutex` `connSlot` map for `O(1)` lookup on `Return` and `Discard`.


## Connection and Transaction State Machines

<br>

```mermaid
stateDiagram-v2
    [*] --> Empty: pool.New() allocates slots
    Empty --> Dialing: CAS Empty to Dialing
    Dialing --> Idle: AuthOK + ReadyForQuery('I')
    Dialing --> Empty: Dial or handshake error
    Dialing --> Closed: pool.Close()
    Idle --> InUse: Borrow() CAS
    Idle --> Closed: pool.Close() sends 'X'
    InUse --> Returning: Return() or Discard() CAS
    Returning --> Idle: Healthy return (no waiter)
    Returning --> InUse: Direct FIFO handoff
    Returning --> Empty: Close dirty/discarded conn first
    Returning --> Closed: pool.Close()
    Closed --> [*]
```

```mermaid
stateDiagram-v2
    [*] --> Idle: Client greeted ('I')
    Idle --> Idle: Query ends with 'I' (return backend)
    Idle --> InTx: Query ends with 'T' (pin backend)
    InTx --> InTx: Query ends with 'T' (keep pinned)
    InTx --> FailedTx: Error ends with 'E' (keep pinned)
    FailedTx --> FailedTx: Error ends with 'E' (keep pinned)
    InTx --> Idle: COMMIT / ROLLBACK ('I')
    FailedTx --> Idle: ROLLBACK ('I')
```

| `'Z'` Byte | Transaction State | `pgshare` Action |
| --- | --- | --- |
| `'I'` (`0x49`) | Idle | Return backend to its atomic slot. |
| `'T'` (`0x54`) | In transaction | Keep backend pinned to this client. |
| `'E'` (`0x45`) | Failed transaction | Keep backend pinned until `ROLLBACK` or `COMMIT`. |


## 64-Shard Server and Memory Budget

<br>

The server distributes clients across `64` cache-padded shards (`counter & 63`). Connects and disconnects lock only one shard. Queries lock zero shards. Accepted TCP sockets enable `TCP_NODELAY` (low latency) and `TCP_KEEPALIVE` (dead-peer detection).

| Component | Per Client | `55,000` Clients | Original Design (`64 KiB`) |
| --- | --- | --- | --- |
| Read + Write buffers (`sync.Pool`) | `4 KiB` (`2 KiB` + `2 KiB`) | `~220 MiB` | `~3,520 MiB` |
| Large-frame chunk (`chunkBufPool`) | `0 B` idle (`32 KiB` borrowed) | `0 B` idle | `~1,760 MiB` |
| Go goroutine stack (initial) | `~2 KiB` | `~110 MiB` | `~110 MiB` |


## Clean Drain Shutdown

<br>

```mermaid
flowchart TD
    A["SIGINT or SIGTERM"] --> B["Close TCP listener"]
    B --> C["Set draining=true (atomic)"]
    C --> D["Pre-size slices; scan 64 shards for idle clients"]
    D --> E["Expire read deadline on idle clients only"]
    E --> F["Wait up to shutdown-timeout for active tx to hit 'I'"]
    F --> G{"Timeout expired?"}
    G -- No --> H["pool.Close() sends 'X' to idle backends"]
    G -- Yes --> I["Set closing=true; close client and active backend sockets"]
    I --> H
```

Startup read and write deadlines stop idle or write-stalled `Slowloris` clients after `dial-timeout`.
