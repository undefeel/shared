# 07-14E — Protected hashing under group serialization

Status: measurement only. No production change. The opt-in harness is
`internal/folder/perf_preintent_hash_test.go`; no durable, wire, or evidence
format changed.

## Question

A pre-push review claimed two local preimage rehashes per group, and suggested
that `apply_group.go` might rehash twice through its empty and nonempty paths.
Both paths are mutually exclusive (`len(g.Entries) == 0` returns before the
commit), so the claim needed to be replaced with an observed stage map and a
measured cost. This report answers: which full-size hashes run inside the
`scanMu`/`saveMu` window, how much each stage costs, and whether a safe change
is justified.

## Fixture and method

One sample is one real protected replacement in a folder with:

- `EnableMassProtection`, one peer, a complete-reset assessment
  (`AssessInboundSnapshot(..., reset=true, complete=true, named=false)`) whose
  result is ordinary admission (`MassChangeAllowed`, no permit, no dwell). The
  baseline holds 16 support files plus 3 targets, so a single replacement stays
  below the 20% threshold.
- History enabled with real volume accounting; each replacement keeps one
  version, and the harness hits the 5-version-per-path limit exactly, hence
  three target paths (`perf/pre-intent-00..02.bin`) used round-robin.
- A real `Fetcher` body (no delta fetcher configured), actual private staging
  in the root, a durable group intent, and verification that the published
  bytes, the index record (hash, size, microsecond-aligned `ModTime`, version
  vector) and the retained history version match. Content is unique per path
  and version so every sample takes the download path instead of reusing bytes
  already published under another name.
- Bodies of 1, 8 and 16 MiB, 2 warmups, 10 measured samples, 1 extra sample
  that also runs a competing lock-bound operation. Captured dimensions:
  full-size hash pass cost (`stableHash` on the published file, 5 timed calls
  after a discarded warmup), hook phase marks `G1..G5`, per-phase flush events,
  and `WriteStats` deltas.

Run:

```
SHAREDIR_PERF=1 go test -count=1 -run "^TestPerfPreIntentHash" -v ./internal/folder
```

The competing operation is `Folder.DurableCursor()` (acquires
`scanMu -> saveMu -> mu`, the same order as `applyGroup`) started from the `G1`
phase hook while both locks are held. The hook waits for the goroutine to reach
the lock attempt before returning, so the overlap is decided by synchronization,
not by a sleep. It cannot deadlock: no path takes these locks in reverse order.

## Stage map (observed call sites)

Full-size reads for one protected, history-eligible replacement of an existing
local file, with mass protection enabled and a CoW-capable filesystem:

| # | Call site | What is read | Locks held | Intent |
|---|---|---|---|---|
| 1 | `reuse.go:77` (`downloadOrReuseWith`) | local preimage, reuse candidate probe | none | pre |
| 2 | `apply_stage.go:287` (`stageApply`) | local preimage | none | pre |
| 3 | `apply_stage.go:111` (`openVerifiedSource`) | staged incoming body | `scanMu+saveMu` | pre |
| 4 | `mass_inbound.go:851` (`validateInboundDiskPreimage`) | local preimage on disk | `scanMu+saveMu` | pre |
| 5 | `apply_stage.go:203` (`verifyIncomingFile` via `validateGroupIncoming`) | staged incoming body, again | `scanMu+saveMu` | pre |
| 6 | `history_handoff.go:721` (`verifyHistorySourceBeforeG2`) | local preimage, again | `scanMu+saveMu` | pre |
| 7 | `apply.go:660` (capture check inside `tree.mutate`) | recovery capture of the preimage | `scanMu+saveMu` | after G2/G3 |
| 8 | `history_inventory.go:54` (carrier object) | retained original | `scanMu+saveMu` | after G5 (settlement) |
| 9 | `history_inventory.go:73` (snapshot object) | CoW snapshot of the original | `scanMu+saveMu` | after G5 (settlement) |

Rows 8–9 exist only when the filesystem provides CoW clones; without CoW there
is one object and one pass. If the content is already present under another
name, `reuse.go:111` and `reuse.go:119` add two more lock-free reads; the
shipped fixture prevents that path by making bodies unique per path.

Totals per group: 5 local preimage reads (2 lock-free, 2 locked pre-intent,
1 locked post-intent), 2 locked pre-intent reads of the staged incoming body,
and 1–2 post-G5 history object reads. Nine full-size passes in this setup, all
of them inside one `applyGroup`; seven hold `scanMu+saveMu`.

Empty versus nonempty path: a group with no changed entries calls
`validateInboundGroupLocked` once and returns before `commitGroupLocked`; a group
with a replacement never enters that branch, and runs `validateInboundGroupLocked`
once (inside the `beforeIntent` callback), `validateGroupIncoming` once, and
`verifyHistorySourceBeforeG2` once per history entry. No path doubles those
validations.

Probe evidence: a temporary env-gated probe inside `stableHash` printed the
calling frame and duration for a 16 MiB run (13 applies). Each of the six
per-apply call sites appeared exactly 13 times, `history_inventory.go:54/73`
appeared 13 times each through `apply_group.go:251` (`settleHistoryReservationsLocked`),
and mean per-call times were 6.76–7.41 ms, matching the 6.15–6.83 ms calibrated
pass. The probe was removed before the final run; the committed harness reports
the counts as named constants and measures everything else through public API,
existing hooks and real files.

## Measurements

Darwin 27.2.0 arm64, Go 1.26.5, APFS (CoW clones in use), local SSD,
`t.TempDir()`, single machine. Values are `min/median/p95/max` in ms over 10
samples. "staging" is `ApplyRemoteResults` start to the `G1` hook (download,
staging, history snapshot, submit, and for requests below the 8 MiB group byte
budget the fixed 25 ms coordinator dwell); "locked" is `G1 -> G2` (durability
flushes plus pre-intent validation); "intent" is `G2 -> G3` (intent write,
fsync, rename, directory sync); "mutate" is `G3 -> G4` (capture check,
publication); "publish" is `G4 -> G5`; "tail" is `G5` to the caller's return
(cleanup marker and history settlement, which includes the two object reads).

| Case | staging | locked G1→G2 | intent G2→G3 | mutate G3→G4 | tail after G5 | total | sync approx (all phases) |
|---|---|---|---|---|---|---|---|
| 1 MiB | 30.056/32.790/35.199/35.199 | 5.997/8.780/11.136/11.136 | 2.921/4.288/7.830/7.830 | 0.669/1.115/3.582/3.582 | 14.266/16.788/21.924/21.924 | 61.349/69.833/73.518/73.518 | 34.478/38.551/54.557/54.557 |
| 8 MiB | 18.405/19.546/21.351/21.351 | 18.005/19.829/22.250/22.250 | 2.938/4.082/4.625/4.625 | 3.265/3.404/3.554/3.554 | 23.638/26.127/27.775/27.775 | 72.539/77.116/82.140/82.140 | 49.117/54.286/63.164/63.164 |
| 16 MiB | 35.143/37.406/40.086/40.086 | 31.575/32.727/36.276/36.276 | 3.092/3.577/4.345/4.345 | 6.297/6.602/6.982/6.982 | 37.329/38.779/41.941/41.941 | 119.010/123.410/128.143/128.143 | 71.132/72.147/76.151/76.151 |

1 MiB staging is larger than 8 MiB staging because a request below
`groupBytes` (8 MiB) waits for the 25 ms group delay, while a request at or
above it is dispatched immediately. Staging is not hash cost and is not
comparable across sizes without removing that difference.

Hash calibration and attribution (one full pass over the published file, then
the structural pass counts above):

| Case | pass median (first) | est. lock-free | est. locked pre-intent | est. post-intent | est. all passes | locked hash share of G1→G2 | non-hash residual in G1→G2 |
|---|---|---|---|---|---|---|---|
| 1 MiB | 0.533 (0.463) | 1.067 | 2.134 | 1.601 | 4.801 | 24.3% | 6.646 |
| 8 MiB | 2.954 (3.045) | 5.909 | 11.818 | 8.863 | 26.590 | 59.6% | 8.011 |
| 16 MiB | 6.152 (6.242) | 12.304 | 24.608 | 18.456 | 55.369 | 75.2% | 8.119 |

Consistency checks: `mutate` median tracks one pass (1.115 vs 0.533, 3.404 vs
2.954, 6.602 vs 6.152); `tail` minus two history object passes leaves the
cleanup/fsync/settlement remainder; `G1→G2` minus four passes leaves a
5–8 ms residual that contains the G1 fsyncs and full-device flush plus the
root and identity checks. Each apply made 24 `fsync` and 6 `FULLFSYNC` attempts
(median, identical across sizes; 27/7 on the first sample of a case, which also
creates the target). The sync approximation sums intervals between consecutive
flush hooks within each phase, so it covers G1, the intent write, G3 directory
flushes, G5 and settlement together; it is not a pre-intent-only figure, and the
last flush of each phase is unbracketed.

Per-MiB rates inside the measured range: one pass costs 0.37–0.39 ms/MiB at 8
and 16 MiB, so the four locked pre-intent passes cost about 1.5–1.6 ms/MiB
plus fixed sync work. The measured locked pre-intent medians are 8.8, 19.8 and
32.7 ms for 1, 8 and 16 MiB.

## Competing lock-bound operation

`DurableCursor()` launched at `G1` waited 40.7 ms (1 MiB), 63.0 ms (8 MiB) and
100.7 ms (16 MiB). That is the remainder of the whole locked window — the rest
of pre-intent plus post-intent mutate, publication, cleanup and settlement —
not the pre-intent interval alone, and not an artificial sleep.

## Run-to-run spread

Six full runs on the same machine (including two during unrelated load):
locked `G1→G2` medians were 8.2–9.4 ms (1 MiB), 17.7–19.8 ms (8 MiB) and
30.8–35.9 ms (16 MiB). Hash pass medians were 0.45–0.53, 2.84–3.19 and
6.15–6.83 ms. Tail and total p95s on the loaded runs roughly doubled
(16 MiB total p95 201 ms against 128 ms on a quiet run). Medians were stable;
treat single-sample outliers on this machine as scheduling noise.

## Assessment of the two-rehash claim

The claim is incomplete. For this protected history-eligible replacement the
local preimage is read in full five times (two lock-free, two inside the locked
pre-intent window, one after the intent is durable), and the staged incoming
body is re-read twice inside the locked pre-intent window. So there are indeed
two *locked pre-intent* local preimage rehashes — `mass_inbound.go:851` and
`history_handoff.go:721` — but they are not the whole picture, and the empty
and nonempty branches of `apply_group.go` cannot both run for one group.

## Comparison with the earlier protected publication criterion

The 07-13 `+25 ms` bound applies to app-level publication p95 in the loopback
workload (five samples per run, scan/queue through durable publication). This
report measures one folder-level group, without network, app queue or scan
scheduling; the numbers are not comparable and none of them is presented as
passing or failing that criterion. Nothing here was extrapolated to 1 GiB: no
such run exists, and the per-MiB rate holds only for the sizes measured.

## Limitations

- One machine (Darwin/APFS, local SSD, warm page cache), one folder, one peer,
  one request per group. Bodies are written by the test process, so every pass
  reads warm cache; cold-cache preimage reads were not measured.
- 13 applies per size because history keeps at most 5 versions per path; the
  three target paths are the same filesystem and the same real code path.
- Sizes 1/8/16 MiB only. The 8 MiB group byte budget changes scheduling at the
  boundary, so staging is not a pure staging measure at 1 MiB.
- Sync durations are bracketed by hook callbacks that fire just before each
  syscall, so each interval is one syscall plus loop bookkeeping; the last
  flush of each phase is unbracketed.
- The pass counts are structural constants in the harness. They were verified
  with a temporary probe, removed before the final run; the probe run's
  per-call means are quoted above, not the committed run's.
- `mutate`/`tail` residuals inherit the noise of the phase timestamps; the
  attribution rests on medians and on matching per-call probe timings.

## Recommendation

No production change is justified by these measurements alone.

- Start-up cost is guarded by distinct trust transitions: preimage identity on
  disk, staged body hash against the accepted record, history source before
  `G2`, capture before publication, and post-commit history object integrity.
  Replacing any of them with `stat`/`mtime` would weaken durability, which this
  task rules out.
- At or below the 8 MiB batch budget, locked pre-intent hashing is 2.1–11.8 ms,
  while `G1→G2` alone leaves a 5–8 ms non-hash residual (durability flushes and
  identity checks) and the whole group makes 24 `fsync` plus 6 `FULLFSYNC`
  attempts, summing to 38.6–72.1 ms of bracketed flush intervals across phases.
  The largest measured hash cost appears only for a 16 MiB single-request group
  (24.6 ms of a 32.7 ms locked pre-intent window).
- If a follow-up is ever scheduled, the only plausible reduction that looks
  safe on paper is collapsing the duplicated verification of the same pinned
  private inode pre-intent (`apply_stage.go:111` then `apply_stage.go:203`, and
  `mass_inbound.go:851` then `history_handoff.go:721`). Each collapse needs its
  own evidence argument and spec; a timing number does not authorize it.

Do not read any 1 GiB figure into this report, and do not treat the lock-free
duplicate (`reuse.go:77` and `apply_stage.go:287` hash the same inode in a row)
as a critical-section cost: it runs before the group takes `scanMu`.
