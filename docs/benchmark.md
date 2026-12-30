# Benchmarking, Concurrency, and Profiling Guide

<br>

This guide records verified benchmarks, the `55,000`-client stress tests, live PostgreSQL `16.16` `pgbench` runs, coverage, fuzzing, and `pprof` steps.


## Go Microbenchmarks and Relay Throughput

<br>

Environment: Windows amd64, `go1.27.5`, Intel Core i5-1135G7 @ 2.40GHz (`-count=3`, median values, `2 KiB` buffers).

| Benchmark | Baseline | Final | Result |
| --- | --- | --- | --- |
| `BenchmarkReadPacket-8` | `59.04 ns/op` (`16 B`, `1 alloc`) | `82.73 ns/op` (`16 B`, `1 alloc`) | copy API (`ReadPacketReuse` is hot path) |
| `BenchmarkReadPacketReuse-8` | not present | `26.41 ns/op` (`0 B`, `0 allocs`) | **`2.24x` faster than baseline** |
| `BenchmarkWritePacket-8` | `18.60 ns/op` (`0 B`, `0 allocs`) | `28.56 ns/op` (`0 B`, `0 allocs`) | zero-alloc buffer write |
| `BenchmarkCopyPacketTo-8` | `39.95 ns/op` (`0 B`, `0 allocs`) | `44.12 ns/op` (`0 B`, `0 allocs`) | spanning-frame fallback |
| `BenchmarkCopyPacketLarge64K-8` | `4,082 ns/op` (`0 B`, `0 allocs`) | `1,637 ns/op` (`0 B`, `0 allocs`) | **`2.50x` faster (`~40 GB/s`, `0` allocs)** |
| `BenchmarkConnNewRelease-8` | `~65 KiB/op` (unpooled) | `121.5 ns/op` (`80 B`, `1 alloc`) | **`~820x` less heap per connect** |
| `BenchmarkForwardResponseSingleRow-8` | not present | `57.45 ns/op` (`0 B`, `0 allocs`) | entire 4-packet `SELECT 1` reply |
| `BenchmarkForwardResponse100Rows-8` | `6,542 ns/op` (`1,621 B`, `103 allocs`) | `487.0 ns/op` (`0 B`, `0 allocs`) | **`13.4x` faster, `0` allocs** |
| `BenchmarkPoolBorrowReturn-8` | `144.7 ns/op` (`0 B`, `0 allocs`) | `57.62 ns/op` (`42.98` best) | **`2.51x–3.37x` faster (lock-free `CAS`)** |
| `BenchmarkPoolBorrowReturnParallel-8` | `139.2 ns/op` (`0 B`, `0 allocs`) | `81.42 ns/op` (`0 B`, `0 allocs`) | **`1.71x` faster (`8` cores)** |
| `BenchmarkPoolBorrowWaitTimeoutFastPath-8` | `134.8 ns/op` (`0 B`, `0 allocs`) | `82.78 ns/op` (`0 B`, `0 allocs`) | **`1.63x` faster (`8` cores)** |
| `BenchmarkServerSimpleQuery-8` (TCP) | `112,886 ns/op` (`145 B`, `4 allocs`) | `59,297 ns/op` (`145 B`, `4 allocs`) | **`1.90x` faster single TCP** |
| `BenchmarkServerParallelQueries-8` (TCP) | `31,541 ns/op` (`147 B`, `4 allocs`) | `37,057 ns/op` (`147 B`, `4 allocs`) | `~27k qps` Windows TCP loopback |
| `BenchmarkServerPipeParallelQueries-8` | not present | `1,984 ns/op` (`0 B`, `0 allocs`) | **`504,032 qps` pure relay** |

```mermaid
xychart-beta
    title "100-Row Relay & Pool Latency (ns/op, lower is faster)"
    x-axis ["Legacy 100r", "Batched 100r", "Pool Before", "Pool After"]
    y-axis "Nanoseconds per operation" 0 --> 7000
    bar [6542, 487.0, 144.7, 57.62]
```

## 55,000-Client Concurrency Validation

<br>

All stress tests run under Go's `data race detector` (`go test -race -count=1 ./...`) using in-memory `net.Pipe()` sockets so OS ephemeral TCP port limits do not cap client count.

| Test | Concurrent Load | Pool Size | Ops / Queries | Failures / Races |
| --- | --- | --- | --- | --- |
| `TestPoolFiftyFiveThousandConcurrentBorrowers` | `55,000` goroutines | `16` slots | `55,000` borrows (`22` discards) | `0` / `0` |
| `TestPoolMassTimeoutStormO1` | `5,000` timed-out waiters | `4` slots | `5,000` `ErrPoolTimeout` exits | `0` / `0` |
| `TestFiftyFiveThousandConcurrentClients` | `55,000` live clients | `32` backends (`1,718:1`) | `110,000` SQL queries + `55,000` `'X'` | `0` / `0` |

`TestFiftyFiveThousandConcurrentClients` holds a barrier until `ActiveClients == 55000`, releases all clients together, checks `maxConcurrent <= 32` and `terminateCount == 0`, and drains cleanly in `25.2 s` under `-race`. The `internal/pool` suite (including `55,000` borrowers and the `5,000`-waiter `O(1)` storm) finishes in `6.2 s` under `-race`.


## Live PostgreSQL 16.16 `pgbench` Results

<br>

Target: PostgreSQL `16.16` in Podman (`Hyper-V`, `2` vCPU / `1 GiB` RAM), `pool-size=5`, `log-level=warn`, `10 s` runs (`0.000%` failures in every run).

| Path | Workload | Clients / Threads | Transactions | Throughput | Avg Latency |
| --- | --- | --- | --- | --- | --- |
| Direct PG (inside container) | Select-only (`-S`) | `5` / `4` (`5 s`) | `98,001` | `19,639.59 tps` | `0.255 ms` |
| Direct PG (Hyper-V `vsock`) | Select-only (`-S`) | `5` / `4` (`5 s`) | `13,405` | `2,687.36 tps` | `1.861 ms` |
| Windows `pgshare.exe` (`vsock`) | Select-only (`-S`) | `50` / `4` | `34,222` | `3,429.77 tps` | `14.578 ms` |
| Windows `pgshare.exe` (`vsock`) | Select-only (`-S`) | `100` / `8` | `27,941` | `2,802.07 tps` | `35.688 ms` |
| Windows `pgshare.exe` (`vsock`) | TPC-B write | `50` / `4` | `2,182` | `213.20 tps` | `234.521 ms` |
| Linux `pgshare` (`4 KiB` run) | Select-only (`-S`) | `50` / `4` | `133,219` | `13,335.46 tps` | `3.749 ms` |
| Linux `pgshare` (`4 KiB` run) | Select-only (`-S`) | `200` / `8` | `131,551` | `13,227.52 tps` | `15.120 ms` |
| Linux `pgshare` (`4 KiB` run) | TPC-B write | `50` / `4` | `4,843` | `480.75 tps` | `104.004 ms` |
| Linux `pgshare` (`2 KiB` final) | Select-only (`-S`) | `50` / `4` | `117,031` | `11,718.65 tps` | `4.267 ms` |
| Linux `pgshare` (`2 KiB` final) | Select-only (`-S`) | `200` / `8` | `68,835` | `6,821.72 tps` | `29.318 ms` |

```mermaid
xychart-beta
    title "Live PostgreSQL 16.16 Select-Only TPS (5 Backends)"
    x-axis ["Direct vsock (5c)", "Win pgshare (50c)", "Linux 2KiB (200c)", "Linux 2KiB (50c)", "Linux 4KiB (50c)", "Direct local (5c)"]
    y-axis "Transactions per second" 0 --> 21000
    bar [2687.36, 3429.77, 6821.72, 11718.65, 13335.46, 19639.59]
```

Switching to `2 KiB` buffers cuts per-client RAM in half (`4 KiB/client` total) so `55,000` live clients stay lightweight while Linux-native loopback still serves **`11,718.65 tps`** at `50` clients (`0` errors).


## Atomic Coverage and Fuzzing

<br>

| Package / Target | Result | Notes |
| --- | --- | --- |
| `internal/config` | `99.0%` | Defaults, env vars, flags, `MaxPoolSize` |
| `internal/pgwire` | `86.5%` | `ForwardResponse`, `ReadPacketReuse`, `trickleConn` |
| `internal/pool` | `85.2%` | Atomic `CAS`, `O(1)` queue, `55k` + `5k` storm |
| `internal/server` | `82.8%` | `64` shards, `55k` clients, Slowloris write stall |
| `internal/` combined | **`86.0%`** | `1153/1340` statements (passes `85%` gate) |
| Repository total | `84.7%` | `cmd/pgshare`: `50.9%` (`0` data races) |
| `FuzzReadStartup` (`10 s`) | `654,227` execs | `0` crashes |
| `FuzzReadPacket` (`10 s`) | `198,661` execs | `0` crashes (`ReadPacket` + `ReadPacketReuse`) |


## Reproducing Benchmarks and Profiles

<br>

```bash
# Benchmarks and benchstat comparison
go test -run='^$' -bench=. -benchmem -count=10 ./internal/... > after.txt
benchstat before.txt after.txt

# Live pgbench (do not pass -d; -d enables debug output)
pgbench -h 127.0.0.1 -p 5432 -U postgres -i -s 1 postgres
pgbench -h 127.0.0.1 -p 6432 -U postgres -S -M simple -c 50 -j 4 -T 15 postgres

# Opt-in pprof and compiler escape analysis
./bin/pgshare -pool-size=5 -pprof-addr=127.0.0.1:6060
go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=10
go tool pprof http://127.0.0.1:6060/debug/pprof/heap
make escape
```
