# 07-13 activity persistence and group batching

## Decision

- Set the activity journal's periodic flush interval to 60 seconds. Keep retries at 2 seconds after a failed write; the interval is fixed and is not reset by new activity, so sustained updates cannot postpone persistence. The orderly stop path cancels and joins the writer, then flushes the latest dirty snapshot.
- Keep group settings at 25 ms, 64 requests, and 8 MiB. A 100 ms delay violates the p95 ceiling in five of six ordinary publication workloads. A 128-request batch exceeds the existing 64-entry group-intent header limit and fails publication. A 32 MiB batch reduces persistence work, but its p95 results are mixed and one interleaved comparison exceeds +25 ms; retain 8 MiB.
- No group-setting combination was justified or tested. No product tuning flags or global overrides were added.

## Method and environment

The accepted starting point is [07-12-copy.md](07-12-copy.md); the owner comparison is [07-11-baseline.md](07-11-baseline.md). The workload uses deterministic temporary fixtures and the `TestPerfWriteWorkloads` helpers. Standard publication samples start immediately before loopback `IndexSince` and end after durable apply (the protected case also verifies complete-snapshot completion); source scan and fixture verification are excluded. The group-only cases start a monotonic timer immediately before concurrent `Folder.ApplyRemote` calls and stop after their durable apply results. No human decision dwell was included.

The main command was run with the integrated defaults and a 5-sample publication set per ordinary workload:

```sh
SHAREDIR_PERF=1 go test -count=1 -run '^TestPerfWriteWorkloads$' -v ./internal/app
```

The group test is a subtest of that command. Group factors were isolated by temporary edits to `internal/folder/group.go`, then restored before the final default run. There were multiple interleaved controls per factor; the byte-limit candidate had two runs. P95 is nearest-rank; with five samples it is the maximum. Group sample counts were 40, 387, or 10; ranges below are min..max. Activity traces used a deterministic logical schedule, called the real `activity.add` and `activity.flush`, and performed actual temp-file writes without sleeps.

Observed host: macOS 27.2.1, Darwin 27.2.0, arm64. `diskutil info /` reports APFS; `/` is an APFS system-volume snapshot. The temporary fixtures use the local APFS-backed test volume. No Linux runtime, reflink/non-reflink Linux filesystem, or real unsupported-clone filesystem was tested. All write figures below are application-level logical counters; no physical device-write counter or NAND wear was measured. Payload and logical CoW sizes remain separate from logical writes.

## Activity persistence

Each value is three controlled repetitions; the final flush is included. `WriteAttempts` are attempts to write the activity temp file, not fsyncs.

| Trace | Interval | Flush calls | Temp-file attempts | Logical activity bytes |
|---|---:|---:|---:|---:|
| Sustained, 1 event/250 ms for 5 minutes | 2 s | 151 | 150 each run | 832,081–839,455 |
| Sustained, same trace | 60 s | 6 | 5 each run | 28,501 each run |
| Sparse, 4 events over 182 s | 2 s | 92 | 4 each run | 1,304–1,314 |
| Sparse, same trace | 60 s | 4 | 3 each run | 1,154 each run |
| Idle, 182 s | 2 s | 92 | 0 each run | 0 |
| Idle, same trace | 60 s | 4 | 0 each run | 0 |

For sustained activity, 60 seconds reduced temp-file attempts by 96.7% and logical activity bytes by 96.6%; the 2-second byte spread was under 1%. Sparse writes fell from four to three, with about 12% fewer bytes. Idle caused no writes at either interval. Every trace verified that the persisted `Days` and `Recent` content equals the in-memory snapshot after final flush.

The writer starts at `Daemon.Run`, not with the folder watcher, so activity received during startup is covered. New events do not reset its periodic schedule. A failed flush leaves the journal dirty and schedules a 2-second retry; retry failures reschedule. Shutdown stops and joins the writer before its final flush. The activity writer does not add fsync/F_FULLFSYNC or alter file/index/history/decision/ACK durability. The README documents the activity-only 60-second crash-loss window.

## Publication latency: 25 ms control vs 100 ms candidate

The four 25 ms control runs showed normal run-to-run and within-run spread. Every row has five publication samples per run. `07-11 / 07-12` are the recorded p95 values in the accepted reports. The 100 ms candidate was measured once; sample ranges and cross-run control p95 ranges expose the uncertainty.

| Workload | 07-11 / 07-12 p95 (ms) | 25 ms control p95 across runs; final-run sample range (ms) | 100 ms p95; sample range (ms) | 100 ms delta vs 07-11 / 07-12 (ms) |
|---|---:|---:|---:|---:|
| Idle scans/status | n/a / n/a | n/a | n/a | n/a |
| Small-file bursts | 67.545 / 64.190 | 63.579–67.645; 59.103–67.645 | 147.225; 143.944–147.225 | +79.680 / +83.035 |
| Single new bodies | 52.270 / 51.904 | 51.798–57.185; 46.513–57.185 | 128.117; 125.191–128.117 | +75.847 / +76.213 |
| Rename/reuse | 88.169 / 85.284 | 74.914–92.084; 70.945–92.084 | 164.242; 153.098–164.242 | +76.073 / +78.958 |
| Delta update | 136.456 / 141.206 | 138.505–143.528; 128.903–142.007 | 135.890; 116.315–135.890 | -0.566 / -5.316 |
| Delete/history restore | 78.328 / 79.293 | 75.105–80.519; 65.523–77.835 | 160.887; 145.269–160.887 | +82.559 / +81.594 |
| Protected receiver | 52.230 / 54.986 | 51.102–54.701; 43.192–52.102 | 128.574; 126.536–128.574 | +76.344 / +73.588 |

The 100 ms candidate exceeds +25 ms against both owner and post-07-12 p95s for five comparable workloads. Delta updates did not regress because staging already dominates their interval, but that does not offset the five failures. The protected case kept mass protection enabled and used actual complete-reset evidence; admission was allowed without a permit, so no approval dwell applied.

## Group batch factors

| Factor | Control | Candidate | Writes/flushes | Publication p95 and spread | Decision |
|---|---|---|---|---|---|
| Delay | 25 ms: repeated p95 57.350–60.950 ms (n=40; final 47.763–57.933 ms) | 100 ms: 135.966 ms (n=40; 123.713–135.991 ms) | Both: 5 groups, 90 fsync attempts, 15 fullsync attempts; logical writes differ only by small metadata noise | Candidate is +75–79 ms vs the interleaved 25 ms controls | Reject |
| Request count | 64: 9 groups for 3 × 129 requests; 477 fsync and 27 fullsync attempts; p95 107.569–108.819 ms (n=387; final 44.739–121.577 ms) | 128: publication fails with `invalid group intent: header` | Existing `group_intent.go` rejects more than 64 entries | No valid candidate p95 | Retain 64; changing the limit would cross the existing intent-format bound |
| Byte limit | 8 MiB: 10 groups, 110 fsync and 30 fullsync attempts; logical writes 94,394,055 / 94,394,041 / 94,394,020 bytes in the three interleaved controls; p95 124.063–130.126 ms (n=10) | 32 MiB: 4 groups, 50 fsync and 12 fullsync attempts; logical writes 94,384,600 / 94,384,581 bytes; p95 141.081 / 154.251 ms (n=10) | Staging/payload stayed 94,371,840 bytes; persistence bytes fell by about 9.2 KiB (9,455–9,460 bytes), with no content-write regression | Candidate ranges 73.204–141.081 and 69.108–154.251 ms; one candidate is +30.188 ms vs its preceding control and +28.248 ms vs the final control | Reject: p95 is mixed and crosses the hard ceiling |

The count candidate was an invalid publication, not a measured performance result: the 128-setting test returned the existing `group_intent.go` header error. The byte-limit candidate's group and flush reductions were repeatable, but its p95 was close to or above the ceiling with wide sample spreads; the owner baseline has no corresponding multi-request byte-limit workload. Evidence is therefore insufficient to select 32 MiB. No combination was warranted after the 100 ms delay failed, 128 requests crossed the header bound, and 32 MiB had uncertain latency.

## Verification and limits

The final requested workload command passed. The focused race command and explicit group-boundary/cancellation race cases passed. Tests cover concurrent activity add/flush followed by a persisted final snapshot, idle no-write behavior, write-failure retry, orderly writer stop/join/final flush, group limits, and cancellation/drain. These results establish application-level writes and publication timing only; they do not establish physical SSD writes, Linux performance, or behavior on unsupported filesystems.
