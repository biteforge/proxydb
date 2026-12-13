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
