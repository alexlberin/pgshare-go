# pgshare

<br>

`pgshare` is a lightweight Go connection pooler for PostgreSQL v3. Thousands of clients connect to `pgshare` and share a small pool of real PostgreSQL backend connections.


## Overview

<br>

PostgreSQL starts one OS process for each direct client connection. Many open processes use extra RAM and increase CPU context switching. `pgshare` keeps a fixed pool of backends open and lends one backend to each active query. If a client starts a transaction (`BEGIN`), `pgshare` pins that same backend until `COMMIT` or `ROLLBACK`.

| Item | Value |
| --- | --- |
| Language | Go `1.27.5` (standard library only, `0` external dependencies) |
| Client / Target Ports | `:6432` → `127.0.0.1:5432` |
| Buffer Memory per Client | `4 KiB` (`2 KiB` read + `2 KiB` write, pooled via `sync.Pool`) |
| Max Packet Size | `16 MiB` (`16 << 20` bytes, enforced before allocation) |
| Verified Concurrency | `55,000` simultaneous clients on `32` backends (`1,718:1`, `0` errors) |
| Pure Relay Throughput | `504,032 qps` (`1,984 ns/op`, `0 B/op`, `0 allocs/op`) |
| Batched 100-Row Relay | `487.0 ns/op`, `0 allocs` (`13.4x` faster than legacy read/write) |
| Coverage (`internal/`) | `86.0%` (`1153/1340`), repo total `84.7%` (with `-race`) |


## Architecture

<br>

`pgshare` uses a `64-shard` client registry (splits lock scope across CPU cores), a batched zero-copy relay, and cache-padded atomic pool slots.

### System Overview

<br>

```mermaid
flowchart TD
    subgraph CLIENT["Clients"]
        C(["psql / application<br/>up to 55,000+ connections"])
    end

    subgraph PGSHARE["pgshare server · :6432"]
        L[/"TCP listener<br/>TCP_NODELAY"/]
        G{{"Local greeting<br/>SSL 'N' → AuthOK → ReadyForQuery('I')"}}
        S[("64-shard client registry<br/>cache-padded atomics")]
        Q{"Backend<br/>pinned?"}
        R[["Batched ForwardResponse relay<br/>4 KiB pooled buffers"]]
        V{"Pre-write<br/>validation"}
    end

    subgraph POOL["Atomic slot pool · max pool-size"]
        P[("CAS slot array<br/>64-byte padded, O(1) idle claim")]
        W{{"O(1) FIFO wait queue<br/>intrusive doubly-linked list"}}
        D(["Dial new backend<br/>while under pool-size"])
    end

    subgraph PG["PostgreSQL · 127.0.0.1:5432"]
        B1[("Backend #1")]
        B2[("Backend #2")]
        BN[("Backend #N")]
    end

    C ==>|"connect"| L
    L --> G
    G -->|"register client"| S
    C ==>|"Query 'Q'"| Q
    Q -->|"no · Borrow(ctx)"| P
    Q -->|"yes · reuse pinned"| R
    P -->|"claimed backend"| R
    P -.->|"no idle slot"| W
    W -.->|"woken by Return / timeout"| P
    P -.->|"empty slot under cap"| D
    D -.->|"dial + handshake"| BN
    R ==>|"forward 'Q'"| B1
    R --> B2
    R --> BN
    B1 -->|"reply batch + ReadyForQuery 'Z'"| V
    B2 --> V
    BN --> V
    V ==>|"valid · Flush to client"| C
    V -.->|"'I' · Return backend to pool"| P
    V -.->|"in transaction · keep pinned"| Q
    V -.->|"COPY or bad 'Z' · FATAL + Discard"| C

    classDef client fill:#e0f2fe,stroke:#0369a1,stroke-width:2px,color:#0c4a6e
    classDef process fill:#f8fafc,stroke:#475569,stroke-width:1.5px,color:#0f172a
    classDef relay fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#78350f
    classDef pool fill:#ede9fe,stroke:#7c3aed,stroke-width:2px,color:#4c1d95
    classDef check fill:#ffedd5,stroke:#ea580c,stroke-width:2px,color:#7c2d12
    classDef db fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#14532d

    class C client
    class L,G,S,Q process
    class R relay
    class P,W,D pool
    class V check
    class B1,B2,BN db

    style CLIENT fill:#f0f9ff,stroke:#7dd3fc,stroke-width:1.5px,color:#0c4a6e
    style PGSHARE fill:#fffbeb,stroke:#fcd34d,stroke-width:1.5px,color:#78350f
    style POOL fill:#f5f3ff,stroke:#c4b5fd,stroke-width:1.5px,color:#4c1d95
    style PG fill:#f0fdf4,stroke:#86efac,stroke-width:1.5px,color:#14532d
```

### Connection Lifecycle

<br>

```mermaid
sequenceDiagram
    participant C as Client (psql)
    participant S as pgshare
    participant P as Atomic Pool
    participant DB as PostgreSQL
    C->>S: SSLRequest (80877103)
    S-->>C: 'N' (plaintext only)
    C->>S: StartupMessage (user, database)
    S-->>C: AuthOK + ParameterStatus + BackendKeyData + ReadyForQuery('I')
    C->>S: Query 'Q' ("SELECT 1")
    S->>P: Borrow(ctx) via lock-free CAS
    P-->>S: backend slot
    S->>DB: Query 'Q' ("SELECT 1")
    DB-->>S: Reply batch + ReadyForQuery('I')
    S-->>C: Batched ForwardResponse + Flush
    S->>P: Return(backend) via lock-free CAS
    C->>S: Terminate 'X'
    S-->>S: Close client only (backend stays open)
```

### Transaction State Machine

<br>

```mermaid
stateDiagram-v2
    [*] --> Idle: Client greeted ('I')
    Idle --> Idle: Query ends with 'I' (return backend)
    Idle --> InTx: Query ends with 'T' (pin backend)
    InTx --> FailedTx: Error ends with 'E' (keep pinned)
    InTx --> Idle: COMMIT / ROLLBACK ('I')
    FailedTx --> Idle: ROLLBACK ('I')
```

## Quick Start

<br>

1. Start PostgreSQL 16 (uses Docker Compose or Podman), build `pgshare`, and start the server:
```bash
make up && make build && ./bin/pgshare -log-level=debug
```
2. Run a test query from a second terminal:
```bash
psql -h 127.0.0.1 -p 6432 -U postgres -d postgres -c "SELECT 1"
```
3. Check transaction pinning. Run `BEGIN; SELECT pg_backend_pid();` in Terminal A. Run `SELECT pg_backend_pid();` in Terminal B while Terminal A stays open. Terminal B gets a different PID. Terminal A keeps the same PID until `COMMIT;`.

On Windows with WinLibs, replace `make` with `mingw32-make` and `./bin/pgshare` with `.\bin\pgshare.exe`.


## Configuration

<br>

CLI flags override `PGSHARE_*` environment variables. Environment variables override default values.

| CLI Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `-listen-addr` | `PGSHARE_LISTEN_ADDR` | `:6432` | TCP address for client connections. |
| `-postgres-addr` | `PGSHARE_POSTGRES_ADDR` | `127.0.0.1:5432` | PostgreSQL `host:port` target. |
| `-postgres-user` | `PGSHARE_POSTGRES_USER` | `postgres` | User name for backends and local auth check. |
| `-postgres-db` | `PGSHARE_POSTGRES_DB` | `postgres` | Database name for backends and local auth check. |
| `-pool-size` | `PGSHARE_POOL_SIZE` | `5` | Max real backends (`1` to `10000`). |
| `-dial-timeout` | `PGSHARE_DIAL_TIMEOUT` | `5s` | Max wait for dialing and client startup. |
| `-wait-timeout` | `PGSHARE_WAIT_TIMEOUT` | `5s` | Max wait to borrow a pooled backend. |
| `-shutdown-timeout` | `PGSHARE_SHUTDOWN_TIMEOUT` | `10s` | Max wait to drain active transactions. |
| `-pprof-addr` | `PGSHARE_PPROF_ADDR` | `""` (off) | Optional HTTP address for `/debug/pprof/`. |
| `-log-level` | `PGSHARE_LOG_LEVEL` | `info` | `log/slog` level (`debug`, `info`, `warn`, `error`). |


## Security and Hardening

<br>

| Guard | Protection |
| --- | --- |
| `16 MiB` packet limit | Stops oversized allocations before reading payloads. |
| Startup read and write deadlines | Closes idle and write-stalled `Slowloris` clients after `dial-timeout`. |
| Empty key check and `256` param cap | Rejects malformed `StartupMessage` packets before greeting. |
| NUL byte sanitization | Stops spoofed fields inside `ErrorResponse` (`'E'`) packets. |
| Pre-write `'Z'` and `COPY` validation | Rejects bad `ReadyForQuery` (`08P01`) and `COPY` (`0A000`) before client write. |
| Close-before-release in `Discard` | Closes broken sockets before freeing slots to respect `max_connections`. |
| Dirty idle connection detection | Drops any backend with unexpected buffered bytes (`Buffered() > 0`). |
| Batched `CSPRNG` (`crypto/rand`) | Fills `4,096` random bytes per syscall for `BackendKeyData` secrets. |


## Quality and Testing

<br>

| Command | Action |
| --- | --- |
| `make fmt` / `make fmt-check` | Format Go files with `gofumpt` and `goimports`, or fail on diffs. |
| `make vet` / `make lint` | Run `go vet` and `golangci-lint` v2 (`25` linters, `0` issues). |
| `make vuln` / `make deadcode` | Run `govulncheck` CVE scan and fail on unreachable code. |
| `make cover` | Run `-race` tests (including `55,000`-client tests) with atomic coverage. |
| `make fuzz` | Run 10-second native Go fuzzing on startup and packet parsers. |
| `make bench` | Run serial, parallel, and pipe benchmarks with `-benchmem`. |
| `make escape` / `make clean` | Run compiler escape analysis or remove build outputs. |
| `make check` | Run `fmt-check`, `vet`, `lint`, `vuln`, `deadcode`, `cover`, and `build`. |


## Performance Summary

<br>

Measured on Windows amd64 (`go1.27.5`, Intel i5-1135G7) and PostgreSQL `16.16` in Podman (`Hyper-V`, `2` vCPU / `1 GiB` RAM).

| Benchmark | Before | After | Gain |
| --- | --- | --- | --- |
| `ForwardResponse100Rows-8` vs legacy | `6,542 ns/op`, `103 allocs` | `487.0 ns/op`, `0 allocs` | `13.4x` faster, `0` allocs |
| `CopyPacketLarge64K-8` (`64 KiB`) | `4,082 ns/op` | `1,637 ns/op`, `0 allocs` | `2.50x` (`~40 GB/s`) |
| `PoolBorrowReturn-8` (lock-free `CAS`) | `144.7 ns/op`, `0 allocs` | `57.62 ns/op` (`42.98` best) | `2.51x–3.37x` faster |
| `PoolBorrowReturnParallel-8` (`8` cores) | `139.2 ns/op`, `0 allocs` | `81.42 ns/op`, `0 allocs` | `1.71x` faster |
| `ConnNewRelease-8` (`sync.Pool`) | `~65 KiB/op` (unpooled) | `121.5 ns/op`, `80 B/op` | `~820x` less heap |
| `ServerPipeParallelQueries-8` | not present | `1,984 ns/op`, `0 allocs` | `504,032 qps` pure relay |
| `pgbench -S` (`50c`, `5` backends, Linux) | `3,614 tps` (`vsock`) | `11,718.65 tps` (`2 KiB`) | `0.000%` errors |

```mermaid
xychart-beta
    title "100-Row Relay Latency (ns/op, lower is faster)"
    x-axis ["Legacy Read/Write", "Batched ForwardResponse"]
    y-axis "Nanoseconds per 100-row reply" 0 --> 7000
    bar [6542, 487.0]
```

See [docs/benchmark.md](docs/benchmark.md) for the `55,000`-client stress test, `5,000`-waiter timeout storm, live `pgbench` comparisons, and `pprof` steps.


## Project Layout and Guides

<br>

```text
pgshare/
├── .github/workflows/ci.yml   # Automated fmt, lint, vuln, deadcode, race, fuzz
├── cmd/pgshare/               # CLI entry point and opt-in pprof HTTP server
├── internal/
│   ├── config/                # Defaults, env vars, flags, strict validation
│   ├── pgwire/                # 4 KiB pooled buffers, batched relay, fuzzers
│   ├── pool/                  # Atomic CAS slots, O(1) FIFO waiter queue
│   └── server/                # 64-shard client registry, greeting, drain
├── docs/
│   ├── how-it-works.md        # Pool math, state machines, memory budget
│   ├── packets-guide.md       # PostgreSQL v3 frames, hex dumps, SQLSTATEs
│   └── benchmark.md           # Benchmarks, 55k test, pgbench, coverage
├── docker-compose.yml         # Local Postgres 16-alpine setup
├── Makefile                   # Build, check, fuzz, bench, and podman targets
├── .golangci.yml              # Linter and formatter config (v2 schema)
├── .gitattributes             # LF line ending policy
├── go.mod                     # Standard library only
└── LICENSE                    # MIT License
```

- [How `pgshare` Works](docs/how-it-works.md)
- [PostgreSQL v3 Packets Guide](docs/packets-guide.md)
- [Benchmarking and Profiling Guide](docs/benchmark.md)


## License

<br>

Created by **alexlberin**. Licensed under the [MIT License](LICENSE).
