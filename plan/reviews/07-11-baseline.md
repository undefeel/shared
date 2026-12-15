# 07-11 logical-write baseline

## Reproduction

Run from the repository root with temporary fixtures only:

```sh
SHAREDIR_PERF=1 go test -count=1 -run '^TestPerfWriteWorkloads$' -v ./internal/app
SHAREDIR_PERF=1 go test -count=1 -run '^TestPerfForcedUnsupportedCloneWorkloads$' -v ./internal/folder
```

Observed on macOS 27.2.1 (Darwin 27.2.0, arm64), with test temp files on `/` backed by APFS (`sealed, local, read-only, journaled`). This is one execution, not a cross-run average. Deterministic bodies, sample count, and fixture sizes are fixed in the two tests; preserve them and use the same commands, OS, and filesystem when comparing 07-12 and 07-13. `fixture_file_bytes` is the measured workload's target body size, not actual transfer or disk-write bytes. The harness snapshots receiver counters immediately around each case; setup and final verification are outside snapshots and elapsed time.

The direct loopback cases use `perfDaemon` fixtures with mass admission disabled on both folders; the test asserts this. Their timings are unprotected workload measurements, not production-protected receiver timings. The additional protected receiver case enables mass protection only on its isolated test folder, obtains a real complete-reset `IndexSince` response, assesses it, and passes the resulting actual evidence through `applyPeerDueWithEvidence`; admission is `allowed` with no permit, so there is no human-decision dwell. It records G1/G2/G5 phase times around the actual group and its pre-G2 evidence validation. Production defaults are unchanged.

Direct publication samples start immediately before loopback `IndexSince` and end after the receiver's durable apply group returns; protected samples start at the same point and end after apply plus complete-snapshot verification. Source scan time is excluded. p95 uses nearest-rank selection; with five samples it is the maximum of those five samples. The protected pre-G2 `start-to-G2` interval includes index request, assessment, fetch/staging, and G1 durability; `G1-to-G2` isolates the interval after the G1 marker through evidence validation to the G2 marker. The idle case has no publication samples. The current 5-second outbound quiet window is explicitly outside these intervals.

## Observed workload results

Times are raw single-run measurements. Byte fields are bytes; groups and flush values are counts.

| Workload | Fixture body bytes | Elapsed | Publication p95 (n) | Logical write bytes | Durable groups |
|---|---:|---:|---:|---:|---:|
| Idle: 5 repeated scans and status queries | 0 | 1.029295875 s | n/a (0) | 0 | 0 |
| Small-file bursts: 5 × 8 × 11 KiB | 450,560 | 5.456456875 s | 67.544958 ms (5) | 482,828 | 5 |
| Single new bodies: 5 unique × 73 KiB | 373,760 | 5.341705375 s | 52.270375 ms (5) | 384,577 | 5 |
| Rename/reuse: 5 × 512 KiB with unchanged donors | 2,621,440 | 5.526259583 s | 88.168667 ms (5) | 19,047 | 5 |
| Delta: 5 one-block 1 MiB updates to one 9 MiB file | 47,185,920 | 5.779063375 s | 136.455541 ms (5) | 5,259,935 | 5 |
| Delete and history restore: 5 × 64 KiB | 327,680 | 5.578512208 s | 78.327791 ms (5) | 24,248 | 5 |

## Counter boundaries and observed deltas

Each slash-separated cell follows its column header. Payload is application-delivered single/batch/delta bytes and is excluded from the logical write sum. Content writes are staging/fallback/delta-patch/history-materialization bytes. Persistence is index-or-snapshot/journal/intent/history-metadata/mass-decision bytes. CoW values are successful clone logical sizes, not writes, and are excluded from the sum. Flush values are fsync/fullsync/barrier-fsync/failures; activity values are persisted bytes/write attempts/write failures.

| Workload | Payload single/batch/delta | Content staging/fallback/patch/history | Persistence index/journal/intent/history/mass | CoW clone logical (excluded) | Flush fsync/fullsync/barrier/failures | Activity bytes/attempts/failures |
|---|---:|---:|---:|---:|---:|---:|
| Idle | 0 / 0 / 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 / 0 | 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 |
| Small-file bursts | 0 / 450,560 / 0 | 450,560 / 0 / 0 / 0 | 0 / 13,271 / 18,997 / 0 / 0 | 450,560 | 90 / 15 / 0 / 0 | 0 / 0 / 0 |
| Single new bodies | 0 / 373,760 / 0 | 373,760 / 0 / 0 / 0 | 0 / 6,639 / 4,178 / 0 / 0 | 373,760 | 55 / 15 / 0 / 0 | 0 / 0 / 0 |
| Rename/reuse | 0 / 0 / 0 | 0 / 0 / 0 / 0 | 0 / 7,144 / 7,600 / 4,303 / 0 | 7,864,320 | 123 / 31 / 0 / 0 | 0 / 0 / 0 |
| Delta updates | 0 / 0 / 5,242,880 | 0 / 0 / 5,242,880 / 0 | 0 / 6,616 / 6,143 / 4,296 / 0 | 141,557,760 | 123 / 31 / 0 / 0 | 0 / 0 / 0 |
| Delete and history restore | 0 / 0 / 0 | 0 / 0 / 0 / 0 | 0 / 14,185 / 5,743 / 4,320 / 0 | 655,360 | 138 / 41 / 0 / 0 | 0 / 0 / 0 |

The raw persistence probe's bytes-by-kind were: small bursts `{intent:18997, log:13271}`; single bodies `{intent:4178, log:6639}`; rename/reuse `{history-manifest:4070, history-owner:233, intent:7600, log:7144}`; delta `{history-manifest:4064, history-owner:232, intent:6143, log:6616}`; delete/restore `{history-manifest:4090, history-owner:230, intent:5743, log:14185}`. These match runtime journal/intent/history metadata counters; there were no index/snapshot or mass-decision writes. Activity-file counters stayed zero because no activity flush occurred during these intervals; this does not mean no in-memory activity events occurred.

## Additional measured paths from the extension run

These are raw, single-run measurements from the exact commands above on the same macOS/APFS host; the original direct-loopback table above is preserved. The forced-fallback test invokes the ordinary `ApplyRemoteResults` download/delta and staged-apply path with a per-root clone-ops seam returning `EOPNOTSUPP`; it uses temporary files and actual file writes, not a global override. This is a simulation on macOS/APFS, not a Linux run or an unsupported-filesystem benchmark. Only rootFS download/apply clones are forced unsupported; history snapshot cloning remains the native platform path.

| Case | Payload single/batch/delta | Staging | Fallback | Patch | CoW logical (excluded) | Network savings (excluded) | Flush fsync/fullsync/barrier/fail | Groups | Elapsed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Forced unsupported: nested new 73 KiB body | 74,752 / 0 / 0 | 74,752 | 74,752 | 0 | 0 | 0 | 11 / 3 / 0 / 0 | 1 | 54.832959 ms |
| Forced unsupported: one-block update to 9 MiB body | 0 / 0 / 1,048,576 | 0 | 18,874,368 | 1,048,576 | 9,437,184 | 8,388,608 | 29 / 7 / 0 / 0 | 1 | 123.838625 ms |
| Protected receiver: 5 × 73 KiB new bodies | 0 / 373,760 / 0 | 373,760 | 0 | 0 | 373,760 | 0 | 55 / 15 / 0 / 0 | 5 | 5.342221708 s |

The forced delta performed two actual 9 MiB fallback copies: one to materialize the delta base and one to materialize the reconstructed body into the apply stage. The 1 MiB patch was applied and the final body hash/version verified; the 8 MiB network-saving estimate was emitted only after verified reconstruction. Its 9 MiB history snapshot used the native APFS history clone and is reported as CoW logical bytes, excluded from writes. The nested new body likewise incurred a 73 KiB download-stage write and a second 73 KiB apply-stage fallback write.

The protected receiver case's logical write sum was 384,688 bytes (373,760 body staging + 6,665 journal + 4,263 intent); activity, history metadata/content, and fallback bytes were zero. Five publication samples had p95 52.230208 ms. Phase p95s were `start-to-G2` 41.624292 ms, `G1-to-G2` 5.150459 ms, and `G2-to-G5` 10.586334 ms. The two G1/G2 intervals are a no-human-dwell allowed admission; they measure this fixture's pre-G2 path, not a pending approval case.

The folder forced-fallback workload elapsed 54.832959 ms for the nested body and 123.838625 ms for delta; it is a separate deterministic callback-backed folder-package test with real staged writes, not a loopback-network measurement. Keep its fixed body pattern, paths, 9 MiB base, and 1 MiB patch unchanged for 07-12/07-13 comparisons. The app protected case remains in `TestPerfWriteWorkloads`, so its fixture inputs are also rerunnable with the app command above.

## Verified materialization and filesystem coverage

The workload's native APFS clone operations succeeded (`cow_clone_bytes` was nonzero and `clone_fallback_bytes` remained zero). The observed paths confirm distinct materializations rather than inferring a second copy from file size:

- Unique new bodies: each 73 KiB body was delivered and staged once; apply cloned each staged body into its sibling apply stage. The batch payload, body staging, and CoW logical counts are each 373,760 bytes.
- Rename/reuse: no body payload or full-body staging occurred. Each of five renames reused an unchanged donor, then staged the reused content for apply; history snapshots also captured the replaced old paths. Those three 512 KiB logical clone operations per sample account for 7,864,320 CoW logical bytes.
- Delta: each update cloned the 9 MiB base into delta staging, captured the old version in history, then cloned staged output into the sibling apply stage: three 9 MiB clone operations per update, 141,557,760 CoW logical bytes total. The five 1 MiB patches and payloads each totaled 5,242,880 bytes; verified estimated network savings were 41,943,040 bytes and are excluded from logical writes. No full-body retry occurred. The loopback server reported 5,244,913 response-body bytes; this is diagnostic response data, not a network-wire counter or part of the write sum.
- Delete/restore: five deleted 64 KiB files were captured and restored through APFS clones (655,360 CoW logical bytes total); no history content copy writes were observed. No GC/delete persistence writes occurred in these workload intervals. When those categories are emitted, runtime accounting assigns them only to history metadata; the concurrent history test verifies the boundary.

The original direct APFS workload did not time fallback; the added forced-fallback simulation is reported in the extension section above, while `TestWriteAccountingCloneFallbackAndCloneSuccess` remains the deterministic partial-copy accounting test. Real unsupported filesystems and other platforms remain untested; do not compare APFS CoW logical sizes to physical SSD/NAND writes. The 5-second outbound quiet window is not part of any interval above.
