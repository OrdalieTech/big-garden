# Release v0.8.9 (2026-12-31)

A canceled concurrent read can interrupt the client just after SQLite has begun the read transaction. On v0.8.8, a timing probe reproduced this and the next 64 reads on the same connection failed. Big Garden now discards the connection when either BEGIN or ROLLBACK fails. A callback error followed by a clean rollback still permits reuse. Public APIs, storage formats, query results and snapshot boundaries are unchanged.

Tests inject failures on both boundaries. Four runs of the timing probe completed 64,000 attempts with 109 cancellations and no subsequent lease failure. The full plain and sealed race suites passed on rerun across 14 packages each. Earlier runs under CPU contention missed short deadlines in two stale-read tests. The native suite, vet and six RustFS packages passed. The production line count remains above target at 9,983 against 8,300, up from 9,982. No application-wide latency gain is inferred.

# Release v0.8.8 (2026-12-31)

A canceled read can leave a verified warm file available for the next reader. This applies only before SQLite starts opening an unchanged file, after verification and a clean close. Recovery preserves a peer's newer file. The next reader must complete the usual checks. The regression test reproduces losing the file on v0.8.7 and verifies a retry without downloading a snapshot.

The new optional `Config.CatchUpCopyPause` field lets operators temporarily release the idle staging copy. Send true to suspend retention and false to permit future copies. The signal is asynchronous. Verify free space separately. Closing the channel preserves the last setting. The existing `CatchUpCopyStop` signal remains permanent. Callers using keyed literals can leave the field unset. Unkeyed Config literals need updating. No wire, file format or consistency rules change.

Full plain and sealed race runs passed across 14 tested packages each. Native tests, vet and six RustFS packages passed. The first plain race run missed the 50 ms restart deadline once and the first RustFS run timed out on a single core. Both suites passed unchanged on rerun. The changes do not establish a general latency improvement. Production code totals 9,982 lines against the 8,300 target, up from 9,950. All other footprint checks passed.

# Release v0.8.7 (2026-12-30)

A follower can keep a staging copy after a single small truncation. It counts discarded pages and carried frames against the same strict replay limit and charges the peak file size through cleanup. Existing multi-delta limits still apply. In a local 32 MiB delete/update test the copy was reusable at 20 of 20 swaps, up from 10. Median bytes read and written by the process per pair fell from 67,070,502 to 543,288 on tmpfs. All live and spare images matched the writer. Process counters do not measure physical disk throughput.

Concurrent read connections now own their policy state and retire after five idle minutes. A forced-discard test released all 96 readers that had remained reachable. After one eight-reader burst with a single continuing reader, private SQLite page caches fell from about 7.56 MB to 0.95 MB. Retired readers may need to reopen on a later burst. SQLite can defer closing file descriptors.

Linux copies can advise the kernel to release previously cold source windows. They retain the first chunk, incomplete tail and pages already hot at the initial survey. On one 96 MiB ext4 fixture the resident source dropped from 24,522–24,580 pages to 8,388. All ten preloaded pages remained resident. The final two copies took 130 and 150 ms vs 123 and 135 ms before. Kernel advice is optional and a concurrent reader may have to reload a page.

The public API, configuration, file formats and consistency rules are unchanged. The production line count is 9,950 against the 8,300 target, up from 9,908. All other footprint checks passed. In repeated runs under contention, the 80 ms read deadline test failed in 8 of 40 runs on each version. The deadline and assertions are unchanged.

The full plain and sealed race runs passed across 14 tested packages each. Native tests, vet and six RustFS checks also passed.

# Release v0.8.6 (2026-12-29)

Staged recovery and spare-copy refresh now reuse the information verified during preflight. Together they read the local delta three times instead of five. Each replay still checks the commit size before writing and verifies the decoded content against its digest. The storage format and remote request counts are unchanged.

Two additional fields in `Stats` expose work a short-lived writer can interrupt. `CompactionReadBytes` counts downloaded input even if publication fails. `PendingMaintenance` counts queued and running post-write tasks. Close still cancels outstanding work. See D58 and D59.

In 480 paired local runs both images matched byte for byte. An 8.49 MB file-backed update took a median 128.60 ms across 48 pairs, down from 136.39 ms. Small in-memory updates varied. At 67 KB the median rose from 1.94 to 2.03 ms. These timings exclude the remote download.

The footprint check counts 9,908 production lines against the 8,300 target, up from 9,866. All other footprint checks passed. The race tests remain sensitive to scheduling. During six paired repetitions on this host the slow-republish test missed its deadline three times on each version. The warm-restart test missed once on the prior version and passed six times here. Both tests passed on the full sealed rerun without changing their deadlines.

# Release v0.8.5 (2026-12-28)

Warm databases over 1 GiB now verify separately from smaller ones on nodes configured for a single recovery, using a shared checksum pace. Canceled checks can leave the queue promptly. Every image still requires verification. The public API, recovery capacity and storage format are unchanged. See D57.

In two paired local runs, three smaller images finished in 1.71 seconds instead of about 17.8 seconds behind a large image. The large check took about 1.36 seconds longer on average. Vet, pure Go tests, local RustFS and plain and sealed race suites passed. Production footprint was 9,866 lines against the 8,300 target, up from 9,846. The other footprint checks passed.

# Release v0.8.4 (2026-12-27)

Big Garden keeps parked SQLite files charged to the cache while they open and wait for existing readers. This prevents a second operation from reserving the same space during a warm attachment. Failed cleanup remains accounted for until removal. No public API or storage changes. See D56.

A regression test caught a competing reservation while 2,139,204 bytes were still in use. The fix passed 20 focused repetitions. Vet, pure Go tests, local RustFS and plain and sealed race suites passed. Production footprint was 9,846 lines against the 8,300 target, up from 9,810. The other footprint checks passed.

# Release v0.8.3 (2026-12-27)

Readers can use a verified replacement while the previous SQLite database closes. Both database images remain charged to the cache until cleanup completes. Failed removal keeps a retryable charge, including when there was room for only one image. Public signatures and storage formats are unchanged. See D55.

A regression test held the old SQLite disconnect callback open. The read previously missed a 500 ms deadline and now completes before disconnect resumes. Vet, pure Go, local RustFS and plain and sealed race suites passed. The footprint check counted 9,810 production lines against the 8,300 target, up from 9,788. The remaining footprint checks passed.

# Release v0.8.2 (2026-12-27)

Takeover verifies a warm attachment before reporting success. An interrupted or damaged attachment cannot report a finite validated age. A failure after ownership changes preserves routing information for recovery.

A verified follower that already holds the exact image of a snapshot-only head can now continue writing without downloading that snapshot again. Local tests observed zero object body reads on this path. Public signatures and storage formats are unchanged. See D54.

Vet, the pure Go suite, local RustFS and plain and sealed race runs passed. Under CPU contention an earlier run missed the stale-read test's 80 ms deadline. We reproduced that timing failure on both the prior release and this change. The footprint check counted 9,788 production lines against the 8,300 target, up from 9,756. The remaining footprint checks passed.

# Release v0.8.1 (2026-12-27)

Capture and restore group adjacent reads of old database pages, with a 64 KiB ceiling. A forced snapshot also reuses each changed page's checksum. Public calls, data formats, verification and replay limits are unchanged.

In local paired tests, a dense 16 MiB preimage fell from 4,096 to 256 reads with exactly the same bytes. All 84 paired captures agreed on the resulting object. Sparse timings varied. See D53.

Vet, the pure Go suite, local RustFS and plain and sealed race tests passed. The footprint check counted 9,756 production lines against the 8,300 target, up from 9,745. The remaining footprint checks passed.

# Release v0.8.0 (2026-12-27)

A reader that encounters a database over its local size limit now keeps the previous image accounted for until it is actually released. The failed sync still returns an error. A later sync can recover when the image fits.

Readers that opt into staging copies can now reuse one across a batch of small, verified updates. The new optional Config.CatchUpCopyIdleTimeout controls how long it may remain idle. Zero keeps the three-minute default. Cache pressure, owner eviction or an explicit stop can release it sooner. Staging copies remain disabled by default. Storage, verification and read semantics are unchanged. See D52.

In 32 local pairs with two small publications per read on a 4 MiB image, median process writes were 4,292,567 bytes with ordinary copies and 85,767 bytes with reuse. These are local process counters. Vet, pure Go tests, local RustFS, plain and sealed race suites passed. The footprint check still exceeds the 8,300-line target at 9,745 production lines, up from 9,732. The remaining footprint checks passed.

# Patch v0.7.8 (2026-12-27)

Cache admission now accounts for a restored image while readers still hold the previous one. The recovery slot is available for other work during this wait. The installed image is charged at its live size after the swap. No protocol, storage format or API changes. See D51.

Vet, pure Go tests, local RustFS, plain and sealed race tests passed. The existing production code budget remains exceeded (9,732 lines against 8,300, previously 9,741).

# Patch v0.7.7 (2026-12-27)

Replaying a delta skips the writes for byte-identical resident pages. Snapshot encoding from a private file copy batches reads up to 64 KiB. No new options, storage format or wire changes. See D50.

Vet, pure Go tests, local RustFS, plain and sealed race tests passed. The existing production code budget remains exceeded (9,741 lines against 8,300, previously 9,725).

# Patch v0.7.6 (2026-12-27)

Compaction checks frame bounds and hashes the local inputs as it counts pages. This removes one of three complete local reads per input. The compactor still starts only after all inputs pass verification. In-place restore keeps its full preflight.

The inline and disk tests count logical bytes. Timing ranges overlap on local disk. Vet, pure Go tests, local RustFS, plain and sealed race tests passed. The existing production code budget remains exceeded (9,725 lines against 8,300, previously 9,734). See D49.

# Patch v0.7.5 (2026-12-27)

A follower now retires a resident image as soon as its checksum fails, before fetching a replacement. Previously a stale read could still see the rejected bytes during a slow or unsuccessful restore. Local files that passed verification can still serve during recovery. The contract for reads admitted before the background check completes is unchanged.

Fault injection reproduced incorrect results with an unchanged head and with one subsequent delta. Both paths now reject stale and grouped reads of the failed image and recover the authoritative rows once storage returns. Vet, pure Go tests, local RustFS, plain and sealed race tests passed. The production code budget remains exceeded (9,734 lines against 8,300, previously 9,730). See D48.

# Patch v0.7.4 (2026-12-27)

A follower now checks the head once when a successful resident checksum took at least five seconds and reads continued during the scan. Verification admission is released before the conditional request. Both admission to storage and the request share the existing attempt timeout. Idle and short scans incur no additional storage calls.

A virtual-time test using a 33 MiB local image reproduced an update left at sequence 1 after the last read. The same test advances to sequence 2 with one catch-up, checks an unchanged head once and settles when storage is saturated. No API or stored format changes.

Vet, pure Go tests, local RustFS, plain and sealed race tests passed. The existing production code budget remains exceeded (9,730 lines against 8,300, previously 9,719). D47 records the cost.

# Patch v0.7.3 (2026-12-26)

Capture decides whether the replay cap requires a snapshot from the same sorted WAL pages used for a delta. A forced snapshot checks the rolling and full image checksums in one scan. Ordinary deltas consume SQLite page data while the driver still owns the buffer. This preserves the object format, thresholds and restore rules.

A local in-memory filesystem benchmark used 1,024 random 3,000-byte rows, one Go thread and eight alternating pairs per change density. Changing all rows brought median bytes allocated per ordinary capture from 9.61 MB to 5.39 MB. At the cap, median time fell from 49.8 ms to 28.6 ms and encoded bytes from 6.27 MB to 3.14 MB. With one changed row, forced capture time was essentially unchanged. These measurements exclude storage requests.

The pure Go, vet, local RustFS and plain race runs passed. The sealed race run passed at GOMAXPROCS=3. The 80 ms stale-read test intermittently missed its deadline under CPU contention, also on the previous release. The existing production code budget remains exceeded (9,719 lines against 8,300, previously 9,701).

# Patch v0.7.2 (2026-12-26)

Paced Linux checksum scans sample page residency one block ahead. They request release of clean 64 KiB windows that were cold before readahead, retaining the header block and existing demand. A concurrent reader may access a range after the sample. These hints are optional and stop on unsupported or ambiguous cache reports. Checksums, read order, pacing and file format stay the same.

Two alternating pairs on Linux 6.8 and ext4 checked a 16 MiB image with five preloaded pages at 64 MiB/s. Both scans kept all five pages and agreed on the checksum. The image occupied 4,096 cached pages after the ordinary scan and 320 after the hinted scan. Elapsed times ranged from 257 to 260 ms. The fixture measures cache residency, not application latency.

Go vet, pure Go tests, local RustFS and focused race tests passed. The footprint check measured 9,701 production lines against the 8,300 target, up 61 lines. All other footprint checks passed.

# Patch v0.7.1 (2026-12-26)

On Unix, raw delta replay now takes a nonblocking exclusive file lock on an existing image. A cooperating local reader holding a shared flock can keep reading the same bytes across a staged swap. The retired image then cannot become a reusable copy. If only in-place or warm replay fits, the update returns a capacity error and can retry after the reader releases the lock. This applies to follower replay and warm recovery. A cache file is still a private implementation detail. The lock does not fence application writes through SQLite.

Three regression cases changed bytes under an open reader on v0.7.0. All three kept byte-identical contents on the patched version and caught up after release. Go vet, the pure-Go package suite, the local RustFS suite and focused race runs with plain and sealed storage passed. The footprint check measured 9,640 production lines against the 8,300 target. The remaining footprint checks passed with the same API and file counts as v0.7.0.

# Milestone v0.7.0 (2026-12-26)

A follower can retain a single verified staging image for repeated sparse changes to large entities. Set `Config.CatchUpCopyMinBytes` to a positive size in bytes to opt in. Zero keeps the existing single-use staging behavior. The spare is evicted first under pressure and expires after three idle minutes at the next sweep. Closing the optional `Config.CatchUpCopyStop` channel disables retention for this Node and asks it to release the spare. The public counters are `Stats.ReusedCatchUps` and `Stats.CatchUpCopyBytes`. See D46 for the ownership and validation rules. Keyed Go literals require no change. Durable formats, read consistency and write identity are unchanged.

Writers can reuse a late warm image of an exact head with complete replay counts. Admission now includes disk-backed recovery spools and intermediate image growth. When a recovery cannot fit, a capacity error may replace an eventual filesystem error. A failed stage unlink remains charged until cleanup succeeds.

On Linux amd64 with Go 1.26.2, four alternating pairs of six measured updates each used a 64 MiB padded database and one 128 KiB replacement at a time after the first untimed swap. The median of the four mean follower times was 43.14 ms with ordinary staging and 2.51 ms with reuse. Process logical writes fell from 66,059 to 307 KiB per update. Each batch read about 800 KB from the in-memory object store. The timings included follower admission, replay, swap and retirement. The test read each version back. The filesystem reported no physical write counts for this test.

Verification included Go vet, the pure-Go package suite, the local RustFS suite, and focused race runs on plaintext and sealed storage. The abrupt-exit test used the local store. The footprint check still exceeds the unchanged 8,300-line target. It measured 9,314 production lines on v0.6.2 and 9,613 here. The other footprint gates passed, including 28 files, 42 exported callables and 18 exported types.

# Patch v0.6.2 (2026-12-26)

A transient warm replay failure retries only the affected link once. Already verified downloads remain available. Unpaced checksum scans buffer sequential reads. Paced background verification keeps its own limits. Focused replay, race and local S3 tests passed.

# Patch v0.6.1 (2026-12-26)

A transient error completing an immutable multipart upload now retries just the completion request. The upload ID and manifest stay fixed. The same four-attempt bound, per-attempt timeout, full jitter and caller deadline apply. A definite denial stops retries. If a reply was lost, a subsequent rejection cannot establish that the object was never written. Without a confirmed success, that outcome remains `Unknown`. Conditional head writes and the storage format are unchanged.

Verification used Go 1.26.2. The fault test checks the part count, uploaded bytes, completion bodies and aborts for throttling, a 503, a 200 response carrying an error, a lost response followed by NoSuchUpload, refusal and exhaustion. `go vet ./...`, `go test ./...` and the storage race suite passed. The root, store, fixture, kit and example packages also passed on the pinned local RustFS image via Docker. No remote endpoint qualification was run for this patch.

The footprint check still exceeds the 8,300 production-line budget. The same tool measured 9,305 lines on v0.6.0 and 9,317 on this patch. File, API and module counts are unchanged.

# Milestone v0.6.0 (2026-12-24)

v0.5.0 plus D43–D45, multipart cancellation hardening, and the sealed heap-flake fix:

- **Warm-image head-delay bounding (D43).** Active followers recheck heads periodically while queued for warm verification without starving foreground work, and check unchanged pages before delta catch-up.
- **GCS XML API dialect (D44).** `Config.GCSXML` (off by default) supports S3-compatible providers using the Google Cloud Storage XML API: `x-goog-if-generation-match` with validated `<generation> <etag>` tokens, `Content-MD5` on single-object and multipart part uploads with full-object SHA-256 verification before publish, `x-goog-hash` CRC32C check on GET, no `x-amz-checksum-*` headers, and unsigned `Accept-Encoding`. Verified against a strict in-process front-end (`TestGCSXML*`, `TestConfigGCSXML`); real GCS XML endpoint qualification remains open.
- **Federated read-only cross-entity queries (D45).** `Node.ReadSet(ctx, members, maxAge, fn)` attaches 1 to 10 local entity images read-only under caller aliases on a private `:memory:` SQLite connection with two-pass canonical key locking (deadlock-free), full read-mode authorizer enforcement across all aliases, `SQLITE_LIMIT_ATTACHED = 0` post-attach, `CodeCapacity` when unique keys exceed `ResidentEntities`, `CodeUnsupported` on `main.*` views/triggers, and honest `Stale == math.MaxInt64` for unproven warm images.
- **Reliability fixes.** Sized sealed-object read buffers to the object instead of allocating 1 MiB per small delta (`TestSealedOpenAllocatesItsSize`), eliminating the `TestHeadDropsItsCandidate` sealed-lane flake (15/15 PASS); fixed a pre-existing multipart cancellation deadlock in `store.S3.PutFile` (`TestPutFileCancel` under `synctest`).

API: 18 exported types (`Member` added) and 42 callables (`ReadSet` added, budget raised from 41). `regexp` removed from production closure.

Evidence at the tagged commit (Go 1.26.0):
- **Local RustFS S3 (`GARDEN_TEST_S3=1`):** `go vet ./...`, root + `internal/store` (`TestS3Files` multipart) + `internal/storetest` + `kit` + `examples/...` PASS; `GARDEN_TEST_SEALED=1` PASS (70.6 s); `GARDEN_TEST_BATCH=1` PASS (66.1 s); `-race` over real S3 (`ReadSet`, `ReadStale`, `TestHeadDropsItsCandidate`, `TestConfigGCSXML`, `TestS3Files`, `TestPutFile`) PASS; `qual doctor --local` 20/20 PASS; `qual faults -repetitions 5` 37/37 lanes PASS; `qual stress -local -hot 1,8,32 -batch 16 -ops 150`: 283.3 / 1,327.4 / 2,004.2 ops/s (0 err, 0 unknown).
- **Remote S3 (`fr-par`):** `qual doctor --remote` 20/20 PASS (1000/1000 create-race and cas-race, 0 unknown); `qual stress --remote -hot 1,8,32 -batch 16 -ops 60`: 21.1 / 116.5 / 167.6 ops/s (0 err, 0 unknown); 5-entity sealed `ReadSet` (3,508 concurrent cross-shard queries alongside 20 live owner updates) + 10 MiB sealed multipart blob verified SHA-256 on follower; 0 objects remaining after cleanup.

# Milestone v0.5.0 (2026-11-24)

v0.4.0 plus what multi-GiB entities and read-heavy consumers need, each recorded as a decision:

- **Multi-GiB entities (D39).** Multipart parts sized to stay within 500 parts, an activation reserves its own size instead of `4 × EntityBytes`, `Limits.SQLiteCacheBytes` and `Limits.MmapBytes`, TEMP objects and `Tx.Prepare` (`*Stmt`) inside a mutation; timeouts no longer overflow above 8.59 GiB and a chunked `Open` resumes.
- **Bounded-staleness reads (D40).** `Node.ReadStale` serves a follower's local image while its proof is younger than `maxAge`, never waits on S3, refreshes in the background and catches up in place from the LTX deltas (`Result.Stale`, `Result.Syncing`); warm files and their sidecars survive a restart, a crash or a SIGKILL.
- **Streaming restore, a local store and key-addressed calls (D41).** A cold activation streams its snapshot into the database without a spool; `Config.LocalDir` runs a Node on a directory instead of a bucket; `ReadKey`, `Write`, `Remove`, `View.QueryRow` and `Tx.QueryRow`; `Route.Bytes` gives an entity's size before activating it.
- **Dependencies.** modernc.org/sqlite v1.63.0 (SQLite stays 3.54.1) with the libc v1.80.1 and memory v1.12.1 it pins, aws-sdk-go-v2 v1.48.0 and service/s3 v1.116.0, lz4 v4.1.34 (research.lock.json).

API: 17 exported types and 41 callables; 8,246 production lines in 28 files, 6 direct modules (budgets amended by D42). Additive for callers: no signature changed, `Config`, `Limits`, `Result` and `Route` gain fields.

Evidence at the tagged commit, Go 1.27.4: `go vet ./...` and `go test ./...`; the root, kit and examples on local RustFS (`GARDEN_TEST_S3=1`); the root again sealed (`GARDEN_TEST_SEALED=1`) and unbatched (`GARDEN_TEST_BATCH=1`) on RustFS; `-race` on the D39-D41 tests; `qual footprint` passes. The sealed lane needed its keys in the D40 tests' own Nodes (they opened keyless followers on a sealed namespace). `TestHeadDropsItsCandidate`, a heap-growth bound, fails about one run in three in the sealed lane, at v0.4.0 too (2 of 6 runs alone); its cause is not investigated yet. Monogram runs its full suite and qualification on this commit before the tag. Still not the PLAN §22 production release, for the reasons v0.1.0 lists.

# Milestone v0.4.0 (2026-11-16)

v0.3.0 plus files through the kit router (D38): `Router.MutateFile` stores a file on the entity's owner and runs a `FileHandler` with its Blob there, `Transport.ForwardFile` and `Router.ServeFile` carry the bytes between Nodes. Breaking for `Transport` implementations, which gain `ForwardFile`; the core API and the formats are unchanged.

# Milestone v0.3.0 (2026-11-16)

v0.2.1 plus five capabilities, each recorded as a decision with its evidence:

- **Files (D33).** An entity holds named files beside its tables: `PutBlob`, `Tx.SetFile` (nil deletes), `Tx.File`, `View.File`, `OpenBlob` (an `io.ReadSeekCloser` and `io.ReaderAt`, every 1 MiB checked). Small files are inline, larger ones immutable objects under the entity's prefix named by ownership epoch, collected by a list-then-judge sweep, deleted with the entity, carried by Export, Import and a Create, copied server-side between entities. Exhaustive model (`TestBlobProtocol`), SIGKILL lanes (`TestProcessKillFiles`).
- **Size (D34).** No ceiling below SQLite's (16 TiB); every object streams through a spool, transfers get size-based timeouts, SQLite's lock page at 1 GiB is handled. `TestEntityAcrossLockPage` takes 1.1 GiB through growth, snapshot, activation, shrink, export and import at 231 MB peak RSS.
- **Off-mutex snapshots (D35).** From 16 MiB, maintenance snapshots without holding the entity mutex: an intent in the head keeps collection a proof. Exhaustive model (`TestSnapshotProtocol`, 3 M states, four controls).
- **Encryption at rest (D36).** `Config.Key` seals every object and blob (AES-256-GCM, 1 MiB segments, a key per object); `namespace.json` binds a namespace to its key. The root suite runs sealed under `GARDEN_TEST_SEALED=1`.
- **Spools in the cache budget (D37)**, and **two-stage vector search** in `vec` (binary prefilter and exact rerank, recall@10 1.000 and 11x faster at 30k vectors).

API: 16 exported types and 31 callables (`Tx.File` raised the budget from 30, D33); 6,280 production lines of a budget raised to 6,500 (D35). Format: heads may carry `pending` and namespaces `key_check`, both absent unless used; a v0.2 library refuses them (fail closed), and v0.3 reads every v0.2 namespace.

Evidence at e267511: `go test` of every package; the root package again with `GARDEN_TEST_BATCH=1`, `GARDEN_TEST_SEALED=1` and `GARDEN_TEST_S3=1` (RustFS); `-race` on the new tests; `qual faults` locally at 10 repetitions: 37 of 37 lanes pass; the store and sealed-namespace tests on Scaleway fr-par; `qual footprint` passes. Still not the PLAN §22 production release, for the reasons v0.1.0 lists (full-length remote campaigns, 24 h soaks).

# Milestone v0.2.1 (2026-11-11)

v0.2.0 plus a build for every OS a consumer ships to: the two calls that were Unix-only, an open that refuses a symbolic link and the node directory's lock, move to `internal/engine/os_unix.go` and `os_windows.go` (`FILE_FLAG_OPEN_REPARSE_POINT` and `LockFileEx` on Windows). Behaviour on Unix is unchanged. Qualification remains Linux only: Windows and macOS compile, they are not qualified to run a node.

# Milestone v0.2.0 (2026-11-11)

v0.1.0 plus the kit package (D26) and the primitives a consumer with deterministic keys needs (D27-D32): a create that left no object no longer blocks its key; `exists` is its own code; a wake handler returns a result handed to a non-blocking hook, with a backoff on failure; the router remembers the routes it learns; a Create is admitted at any age, so a create cut between birth and head is resumed by its Request at any time, and only a tombstone refuses an expired ID; Wakes creates its shards under a constant Request. Still not the PLAN §22 production release, for the reasons v0.1.0 lists.

Model qualification on this model: complete and passing G, I, BR, F, D, DT, DU, DA (190 M states) and CD (557 M states, containing C0); C shows only finding F1, accepted by D14; P, O, B, DR and CA stop at their state budget (150 M; CA 800 M) with no violation, as P, O, B and DR did for v0.1.0; 1 M random traces (R323) pass; all 16 negative controls are detected. `go test ./...`, and the root and kit packages on local RustFS, pass.

# Milestone v0.1.0 (2026-11-10)

The implementation is complete against PLAN M0-M9 and the 2026-11-10 review,
and every local safety check passes. It is **not** the PLAN §22 production
release: `qual report` refuses that, because the full-length remote campaigns
and some local campaigns have not run (list at the end). Evidence is regenerated
by `qual report --artifacts=artifacts` (qualification.md, manifest.json); this
file summarizes it at commit `ccd9576` plus this file.

## What it is

A pure-Go library that stores each entity as one SQLite database in S3: a
mutation is a local transaction, an immutable LTX object and one conditional PUT
of the head. Guarantees and non-guarantees: doc.go. Protocol: docs/PROTOCOL.md.
Every amendment to the plan: docs/DECISIONS.md D1-D26. Operating it:
docs/OPERATIONS.md. Measurements: docs/PERFORMANCE.md, docs/COST.md.

## Evidence

- **Fault matrix** (`qual faults`, PLAN §16): 29 of 29 rows pass locally at 100
  repetitions per failpoint; 18 rows fully covered, 11 partially (gaps listed by
  `qual faults --list`). Kill harness lanes, with and without batching, pass on
  the release commit.
- **Model checker**: group commit, shared validation and reads riding a batch,
  follower reads, tombstones and recreation are modelled. Complete without
  violation: D, DT, DU, C0, CD, G, I, BR, F (up to 99 M states each).
  Inconclusive at the state budget, without violation: DR, B and P (150-200 M).
  1 M random traces pass; every one of the 16 negative controls is caught.
- **Soaks, re-verified from the raw histories by `qual check`**:
  - 11.5 h local (2026-11-08): 1.99 M acknowledged writes, 3.66 M strong reads.
  - 3.5 h local and 3.5 h from three Boat hosts on Scaleway fr-par (D21 build):
    597,560 and 449,101 writes.
  - 1 h compressed on the release commit (300 ops/s, a fault every 20 s, 179
    faults): 979,433 operations, 294,251 acknowledged writes.
  - In all of them: no lost, duplicated or phantom write and no
    linearizability violation (1,472 + 1,472 + 398 windows checked).
- **Resources**: the 1 h soak's long-lived node held a 35-50 MiB Go heap with
  31-47 resident entities (the publication-chain leak fixed on 2026-11-10 had
  reached 1.1 GB); its RSS still rose 12% in the last 15 minutes, which only a
  24 h run can tell from warm-up (the §18.3 growth gate is marked fail).
- **Performance**: inside fr-par a mutation is one conditional PUT (p50 34 ms;
  Scaleway's own 4 KiB PUT is 32 ms), a strong read one head GET (p50 4 ms), a
  cold activation 38 ms for 1 MiB and 158 ms for 16 MiB; a warm reactivation
  (D21) 4-29 ms locally. One hot entity: 170 updates/s with 32 writers, 1,409
  reads/s with 16 readers, 168 writes/s and 173 reads/s mixed.
- **Footprint and build**: 4,703 production lines of the 6,000 budget, 15
  exported types and 26 callables, 4 direct and 21 runtime modules, a 13.7 MB
  stripped consumer, no native code; two clean builds (one offline) hash
  identically.

## Open

- **kit directory** (uniqueness claims): designed (.work/FABLE_KIT_DESIGN.md),
  not built until a consumer needs it; backup, router and wakes are built (D26).
- **Campaigns** that `qual report` requires and that have not run on the
  release commit: `qual faults --remote` (20 repetitions), Q0-Q7 ×3 on an idle
  machine, a 24 h local and a 24 h remote soak, the race campaign artifact.
- **Partial fault rows**: EIO beside ENOSPC, a 60 s outage, Export racing
  Collect, a clock jump on the owner, an entity-level 32-way create; seeded
  replay of failing runs.
