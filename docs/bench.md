# Benchmarks: holding the `small` budget

How proxydb is measured against the budgets in
[`docs/plan/lean-runtime.md`](plan/lean-runtime.md) (D1: 0.5 vCPU, 128 MiB).
Each phase adds its numbers to the table at the end.

## Running it

```bash
cargo build --release --bin proxydb-bench
docker build -t proxydb:bench .                 # or any image, e.g. proxydb:local
sample/bench/run.sh proxydb:bench -- \
  --tenants 100 --active 30 --rows 20000 --concurrency 32 --rate 200 --duration 60 --big-result-mb 200
```

`run.sh` starts the image with `--memory 128m --memory-swap 128m --cpus 0.5`
(override with `--memory` / `--cpus`, and pass server variables with
`--env K=V`). The certificates and tenant files go in a fresh temporary
directory that is removed afterwards. It never touches `./data` or the
stack. While the bench runs, it samples `docker stats` every half second,
then prints the peak, whether the container was OOM-killed, and what
`/metrics` said at the end.

`proxydb-bench` (in `sample/bench/bench.rs`):

1. **Setup.** `--tenants` files, each with an `items` table of `--rows` rows
   (about 4 MB per tenant at 20,000 rows).
2. **Load.** For `--duration` seconds, `--concurrency` workers spread
   over the first `--active` tenants, at `--rate` operations per second in
   total (0 = flat out). The mix is `--read-ratio` reads (40 % point, 40 %
   50-row range, 20 % a `GROUP BY` over the whole table) and the rest
   writes (60 % update, 30 % insert, 10 % an interactive transaction).
3. **Big result.** One query for about `--big-result-mb` MB, then a check
   that the server is still up.

On macOS, OrbStack runs native arm64 images, so the CPU numbers are not
emulated. Measure on a quiet machine: the bench client shares the CPU.

## Results

The target scenario: 100 tenants, 30 active, 20,000 rows, 32 workers, 200
ops/s, 60 s, then a 200 MB result.

| Build | Limit | Peak memory | Reads p50 / p99 | Writes p99 (update) | 200 MB result | Notes |
|---|---|---|---|---|---|---|
| baseline (`proxydb:local`, master before R) | 128 MiB / 0.5 | **OOM-killed during setup** | — | — | — | every touched tenant stays open with a 20 MB cache |
| baseline | 1 GiB / 0.5 | **557 MiB** | 20.8 / **104** ms | 104 ms | returned, 206 MB | 100 connections cached. Point reads wait behind `GROUP BY`s on the async workers |

Baseline taken 2026-12-14 with `sample/bench/run.sh` as above.
| L1, `PROXYDB_PROFILE=small` | 128 MiB / 0.5 | **55–60 MiB** (4 runs) | 1.2–7.6 / **45–63** ms (median ≈ 54) | 54–100 ms | **refused in 0.1 s**, server up | 32 tenants open at most, 48 MiB SQLite heap ceiling |
| L1, `standard` | 1 GiB / 0.5 | 362 MiB | 24.3 / 111 ms | 111 ms | returned, 206 MB | `standard` keeps its old limits. Latency is the baseline's |
| L2, `small` | 128 MiB / 0.5 | 55–60 MiB, RSS 61 MiB | 1.4–4.6 / 55–65 ms | 70–103 ms | refused | image 19.6 MB (was 22.5). Within L1's noise |
| L2 lite, `small` | 128 MiB / 0.5 | 55–64 MiB, RSS 61 MiB | 1.9–4.0 / 46–58 ms | 45–61 ms | refused | image **17.7 MB**, no Postgres engine. Within L1's noise |
| L2 + mimalloc, `small` | 128 MiB / 0.5 | 65–109 MiB, **RSS 100 MiB** | 2.1–2.9 / 48–53 ms | 62–102 ms | refused | 60 MiB RSS with `MIMALLOC_PURGE_DELAY=0`, no faster. Kept opt-in (`--features mimalloc`) |
| L3, `small`, no cap on concurrent SQLite calls | 128 MiB / 0.5 | 55–59 MiB | **0.7–0.9** / **111–194** ms | 102–265 ms | refused | parallel aggregates spend the CFS quota early in each period, then every thread is throttled |
| L3, `small` (1 slot, the default at 0.5 vCPU) | 128 MiB / 0.5 | 55–59 MiB | 2.6–4.6 / **54–55** ms | 68–85 ms | refused | point reads p99 43–50 ms |
| L3, `small`, `PROXYDB_SQLITE_THREADS=2` | 128 MiB / 0.5 | 56 MiB | **0.6–1.0** / 50–90 ms | 100 ms | refused | faster median, noisier tail |
| L3, `standard` | 1 GiB / 0.5 | 360 MiB | 22.7 / 107 ms | 111 ms | returned, 206 MB | unchanged from baseline |
| L4, `small` (2 readers) | 128 MiB / 0.5 | 55–60 MiB | 1.9–3.5 / 41–56 ms | **125–146 ms** | refused | reads no longer queue behind writes; with one SQLite slot, writes wait behind more reads |
| L4, `small`, `PROXYDB_SQLITE_READERS=0` | 128 MiB / 0.5 | 55 MiB | 3.1–4.4 / 46–47 ms | 47–61 ms | refused | L3's behaviour |

Runs are noisy at half a CPU: the stack's 27 containers share the OrbStack
VM. Compare medians of several runs, not single numbers. After L1, `small`
holds the memory budget with room to spare, and reads miss the 50 ms p99
target by a few ms. L3 (SQLite off the async workers) is aimed at that
tail.

L2 (allocator, LTO, debug-level spans, the registry cache, the lite build)
moved nothing past the noise at this load. Reads still wait behind
`GROUP BY`s on the async workers, which L3 removes. The lite build saves
image size, not memory: the Postgres code is cold when no tenant uses it.


L3 moves SQLite to blocking threads. At half a vCPU and 200 ops/s the
aggregates alone use most of the CPU, so the tail is set by queueing, not
by where SQLite runs. Running SQLite calls in parallel past the quota made
the tail worse (CFS throttling), so their concurrency is now capped at the
usable cores (`PROXYDB_SQLITE_THREADS`). What L3 buys at this size is
async workers that are never blocked (TLS handshakes, the metrics
listener and the Postgres engine keep running during a long scan) and
real parallelism once there is more than one core.

Open: `standard` reads have a p50 of 22 ms where `small` reads have 1–5 ms,
on the same load and CPU, since the baseline. Each profile's page cache
(20 MB against 2 MB per tenant) is the first suspect. Not chased yet.

L4's readers don't speed this bench up: at half a vCPU there is one SQLite
slot, so a read that no longer waits for the tenant's writer waits for the
slot instead, and writes now queue behind more reads. Their point is the
case this bench doesn't have: a read during another caller's long
interactive transaction answers at once instead of waiting for the
transaction (`reader_tests::a_read_does_not_wait_for_an_open_transaction`).
`small` keeps 2 readers per D5. Whether its write tail is worth that is a
question for the stack soak, with `PROXYDB_SQLITE_READERS=0` as the
fallback.
