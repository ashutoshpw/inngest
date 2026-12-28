# R118 direct schedule wake A/B

This archives a bounded A/B run of the direct schedule wake change against the
same source snapshot. It is diagnostic evidence for one workload, not a
performance claim.

## Setup

- Baseline Rust binary came from source `ea42679c7afcb8f896745a44d5dff40f9ae32ad6`.
- Wake binary used the same archived source plus the uncommitted wake-only
  patch. Patch SHA-256:
  `6ff6bfb966e9e438f093369bce1db5a47790679631d06e8a1951dfc1ee524931`.
- Baseline Rust binary SHA-256:
  `f410d8fcf442fab5f0ffd4c7fe0edca1d69f858d91f7eaf9cd9b6a88607aa92a`.
  Wake Rust binary SHA-256:
  `05d99c89d0dcf95b6f197a16b2b55289967d72a6e76e1fc03b69a6e2c4e7f805`.
- Go binary SHA-256 in both runs:
  `50ebb761fb0546a4bb4324a7c769386bce2a44ee4797f935c80928490b869b9b`.
- Rust/Cargo 1.94.0 release builds; R118 runner source HEAD was
  `61124df7bd11b28692646a3b364c4178fc582ab6`.
- Both matrices used 16 runs per trial, one step per run, three repeats, two
  validated warmups, eight workers, four senders, seed `inngest-r118-v1`, and
  matching 2 CPU / 2 GiB limits on CPUs `1,3,4,7,9,13,14,15`.

## Throughput results

Medians across three trials:

| Backend | Wall ms | Runs/s | Run p50 ms | Run p95 ms | SDK p50 ms | SDK p95 ms | CPU seconds | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Go control, baseline window | 211.940 | 75.493 | 165.241 | 209.170 | 0.109 | 0.170 | 0.210 | 119.01 |
| Rust baseline | 522.281 | 30.635 | 315.789 | 478.296 | 0.128 | 0.183 | 0.520 | 38.19 |
| Go control, wake window | 198.865 | 80.457 | 163.176 | 197.596 | 0.114 | 0.205 | 0.200 | 119.35 |
| Rust wake | 486.017 | 32.921 | 262.944 | 446.587 | 0.147 | 0.214 | 0.510 | 38.73 |

All six Go trials and all six Rust trials completed 16 runs, 16 steps, and 32
SDK requests with zero errors or retries. Rust median wall time decreased 6.9%
and throughput increased 7.5% in this small sample. The wake trial wall times
were `443.493, 486.017, 1637.968 ms`; the last trial is a large outlier while
its Go control trial completed in 198.865 ms. The baseline Rust trials were
also variable (`479.591, 847.783, 522.281 ms`). The Go control medians changed
between windows too, so this matrix does not isolate a stable improvement.

## Idle sample

Separate sequential 20-second idle samples used fresh Valkey and service
containers with the same CPU and memory limits. No workload events were sent.

| Variant | Service CPU cores | Peak RSS MiB | Host 1m load before/after | Mean selected-CPU idle |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 0.0080 | 31.85 | 5.45 / 6.59 | 81.8% |
| Wake | 0.0085 | 32.38 | 6.63 / 6.54 | 86.1% |

The host had 32 logical CPUs and other long-running containers. Selected-core
idle varied across CPUs and windows. These two samples show similar service
idle CPU and RSS, but are directional only. The throughput runner did not
collect a pre-run/full-run host load snapshot.

## Limits

The workload covers one short one-step path on one host. The baseline and wake
Rust sources are byte-identical except for the recorded temporary wake patch,
but the patch is not committed. Go and Rust use different SQLite drivers, and
resource sample counts are small. The third wake Rust trial was unexplained.
No performance claim should be made from this result alone.

The companion JSON keeps per-trial aggregate latency, CPU, RSS, completion
counts, binary hashes, and workload digests while omitting run IDs and local
log paths.
