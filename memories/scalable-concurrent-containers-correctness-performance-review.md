
### Test organization and future-size suggestions on 2026-11-15
- User requested cancellation test moved to src/tests/unit_tests.rs and use statements hoisted to module scope; moved to tests::unit_tests::hashmap::relocate_bucket_async_cancellation with all needed imports at hashmap module scope. unit_tests already excludes Loom, so per-test Loom cfg removed. No production behavior changes in this follow-up.
- Validation: HashMap module 32 tests pass with serde/equivalent; Clippy -D warnings, rustfmt, diff check, and Loom test compilation pass.
- User also requested unrelated ideas for shrinking Hash* futures, list only. Candidates: reduce values live across awaits/recompute indices, consolidate shared operation state and reduce nested frame duplication, flatten migration/lock-wait state machines, eliminate trivial async wrapper frames via small mapping futures, optionally box only rare resize branch (allocation tradeoff), avoid duplicated large owned input storage in custom futures. Size effects require measurement; async fast paths and inline attributes alone do not reduce worst-case future size.



### Item #3 fixed on 2026-11-15 (uncommitted; supersedes resumed static-review status below)
- User requested a simple fix. src/hash_table.rs now establishes ExitGuard before target acquisition, tracks acquired prefix, and unlocks only acquired targets on cancellation/early return. Cleanup reinstantiates AsyncGuard's Guard before releasing locks to preserve array lifetime. While loop reuses tracked end index to keep future growth to 16 bytes; no extra production allocation.
- Added hash_table::tests::relocate_bucket_async_cancellation: block each of four target buckets, poll migration to Pending, cancel, and verify source/all target locks are obtainable. Debug and release pass.
- Increased HashMap future-size budgets by 16 bytes in src/tests/unit_tests.rs to account for cleanup state.
- Validation: serde/equivalent lib suite 131 passed, 2 ignored; Clippy tests with -D warnings, rustfmt, git diff --check, and Loom test compilation passed. Full Loom/Miri not run.
- Only src/hash_table.rs and src/tests/unit_tests.rs edited; untracked memories/ left untouched. Not committed. #1 remains will-not-fix; #2 remains resolved; #4–17 deferred.



### Review resumed on 2026-11-15
- Continued with #3; current relocate_bucket_async still forgets target Writers before subsequent awaits and installs cleanup only after all locks are acquired. Writer Drop releases locks; cancellation cannot release forgotten Writers. High-confidence static finding remains open, not runtime-reproduced.
- Fix should establish acquired-prefix cleanup before the first await or retain RAII Writers, preserving array lifetime across AsyncGuard resets.
- No source edits or tests in this resumed pass. Workspace diff query did not complete; cleanliness is unknown.



## Current disposition after commit da89c93 (supersedes historical status below)
- User requested brief review of their simplified non-test implementation, tests, commit, and closure of #1/#2.
- Commit: `da89c93c7063fce5c2aab874803e7630dd42e2f8` (`fix(tree_index): preserve ownership on leaf split panics`). Committed only src/tree_index/leaf.rs, src/tree_index/leaf_node.rs, src/tests/unit_tests.rs; 169 insertions, 11 deletions.
- **Item 1 / C1: CLOSED — WILL NOT FIX**, by explicit user decision. Do not treat as an active follow-up or describe it as technically fixed.
- **Item 2 / C2: CLOSED — RESOLVED**, implemented and regression-tested in the above commit.
- User simplification retained as written: `insert_frozen<const UPSERT: bool>` now returns `Option<(K,V)>` (None success; Some duplicate); capacity is a caller precondition enforced by debug assertion, not a returned Full result. Both split branches guarantee at least one vacant initialized slot (two-way splits put fewer than DIMENSION.len entries into each target, reorganization copies at most 3/4 leaf capacity). Exclusive/unpublished access permits no CAS/retry loop and relaxed stores; FROZEN retained until comparisons/insertion complete, then unfreeze provides Release publication. Return converted to InsertResult only at split_insert end. Repeated capacity assertion harmless; no blocking non-test review issues found, no extra source edits during review.
- Current regression test renamed by user to `tests::unit_tests::treeindex::leaf_split_cmp_panic`; earlier verbose name and extra standalone panic helper test are historical. Current direct helper test `tree_index::leaf::test::insert_frozen` remains. Test code was executed, not separately reviewed per user's non-test-only review request.
- Validation of simplified version: `cargo test -p scc --lib --features 'serde equivalent'` and release equivalent EACH 130 passed, 2 long benchmarks ignored, 0 failures. Clippy tests with serde/equivalent, rustfmt checks of changed Rust files, git diff --check, and Loom-feature test compilation passed. Full Loom/Miri and Criterion reruns not performed.
- Postcommit status showed an uncommitted CHANGELOG.md modification and untracked memories/. Left both untouched/out of commit; do not remove/stage them without user request.
- Items 3–17 remain open/deferred with stable numbering. Earlier observations and proposals below are historical and do not override these dispositions.



## Implemented resolution for #2: exclusive insert_frozen (latest status)
- User proposed implementing `insert_frozen` for exclusively owned frozen leaves to avoid CASes; implemented that approach, superseding the earlier re-freeze-on-unwind suggestion. #1 remains out of scope and all other review issues deferred.
- `src/tree_index/leaf.rs:828`: added `Array::insert_frozen<const UPSERT: bool>`. Caller must ensure exclusive access to an unpublished frozen/nonretired array and immediately unfreeze after successful insertion before further potentially panicking operations. Computes ordering/duplicate/upsert metadata entirely before mutation, then moves actual K/V into a free slot and uses relaxed bitmap/metadata stores. Preserves FROZEN bit; no CAS, reservation, snapshot duplication of input K/V, retry loop, or reservation rollback needed. Full/duplicate results and comparison panics leave array unchanged. Preserves existing capacity behavior: UPSERT returns Full when all slots initialized; non-upsert can still report Duplicate on a full array. Publication ordering remains provided by unfreeze's Release store.
- `src/tree_index/leaf_node.rs:669–675` and `720–722`: both two-leaf split and single-leaf replacement call insert_frozen while copies remain non-owning, THEN unfreeze immediately after return, before debug assertions and existing link/tree publication. No changes to link locking/publication protocol. On comparison panic original rollback unfreezes old leaf, while temporary copies remain frozen and do not drop copied reachable values.
- Expanded unit repro at unit_tests.rs:2610 to cover routing comparison panic vs first insertion-internal comparison panic, each for ordinary insert and upsert. Non-owning indexed Drop counters ensure no actual double-free in the regression. All four cases now pass in debug and release.
- Added direct `tree_index::leaf::test::insert_frozen` at leaf.rs:1621: ordering, duplicate no-mutation, upsert replacement, full capacity, frozen-bit persistence, and visibility after unfreeze.
- Added direct `tree_index::leaf::test::insert_frozen_comparison_panic` at leaf.rs:1673: ordinary/upsert comparison panic leaves metadata and bitmap unchanged; only failed input dropped before restoring old ownership, with exact overall drop count after cleanup.
- Validation: `cargo test -p scc --lib --features 'serde equivalent'`: 131 passed, 2 long benchmarks ignored, no failures. Release TreeIndex unit suite 29 passed (includes expanded repro); release insert_frozen helper tests 2 passed. `cargo test -p scc --lib --features loom --no-run` compiles. Clippy with tests/serde/equivalent, rustfmt, and git diff --check clean. Full Loom/Miri not run. Criterion benchmarks not rerun or overwritten; CAS removal is structural, not a measured speedup claim.
- Modified only src/tree_index/leaf.rs, src/tree_index/leaf_node.rs, src/tests/unit_tests.rs (besides updating this memory). Working tree also contains untracked memories/ backing memory storage; do not remove it.


## Stable user-facing numeric references

Use these numbers in future discussions; the detailed C/P/B labels elsewhere in this review remain unchanged.

### Correctness and validation
1. HashIndex non-atomic fingerprint read/write race — CLOSED: WILL NOT FIX (user decision).
2. TreeIndex leaf-split panic causes duplicate ownership/double drop — CLOSED: RESOLVED in da89c93.
3. Async resize cancellation leaks acquired target-bucket locks — FIXED AND REGRESSION-TESTED, uncommitted on 2026-11-15.
4. Unchecked allocation layout arithmetic and unsafe preconditions.
5. Periodic guard refresh condition never executes.
6. Concurrent Serde serialization length can disagree with emitted entries.
7. Loom/Miri validation blind spots.

### Performance candidates
8. Amortize guard creation using bounded read batches.
9. Optimize reverse-tree traversal and descending insertion.
10. Tune resize work budgets and overflow allocation.
11. Investigate HashMap read-lock contention and async fast-path overhead.
12. Diagnose high-thread-count throughput declines with controlled runs.

### Benchmark interpretation and coverage
13. Cache saturated-get benchmark measures only misses.
14. Criterion mixed read/write and insertion throughput groups are single-threaded.
15. Instrumented growth benchmark does not save maximum latency; timers contaminate throughput.
16. HashIndex/TreeIndex scans have different entry counts; normalized costs are similar.
17. Warmed-up insertion reserves capacity but does not establish warmed pages; insertion sample footprint also varies with Criterion iterations.


# scalable-concurrent-containers: correctness, concurrency, and recorded-performance review

## Scope and provenance
- Requested by user: review codebase, list potential data races/correctness issues and possible performance improvements, taking already recorded Criterion cargo bench results into account; record findings in memory. User subsequently said “go ahead.” No request to implement fixes.
- Reviewed 2026-11-13 in `/Users/I064499/SAPDevelop/scalable-concurrent-containers`, package `scc` 3.9.0, commit `364433f1ce8f090b5fb1bf518943de9899285b32`. Working tree clean at review checkpoints. No repository files changed by this review.
- Platform: arm64 macOS; active toolchain stable-aarch64-apple-darwin.
- Read shared hash-table/bucket/allocation/reclamation code, tree leaves and splitting/node paths, async utilities, public container paths, tests/models, Serde, all four Criterion benches, extended benchmark documentation/adapters/CSV results. This is a targeted concurrency/safety review, NOT a complete proof of correctness or exhaustive audit of every public API/dependency.
- Criterion evidence from existing `target/criterion/**/new/estimates.json` and `benchmark.json`, with base and named `baseline-2026-11-13-updated` directories also present. Representative new estimate timestamps are 2026-11-13 20:57–21:00 local. Did NOT rerun cargo bench or overwrite existing baselines. Means are observed workload measurements, not demonstrated effects of proposed fixes; artifacts do not independently establish exact source/compiler/flags provenance.
- Validation: `cargo test -p scc --lib --features 'serde equivalent'`: 128 passed, 0 failed, 2 long benchmark tests ignored. `cargo test -p scc --lib --features loom --no-run` compiled; `cargo test -p scc --lib --features loom tests::models::hashmap_emptied -- --exact`: 1 passed. Full Loom state spaces, Miri, and ThreadSanitizer NOT run.

## 1. Potential data races / correctness issues, prioritized

### C1 — P0: non-atomic HashIndex fingerprint scan races with writers (high-confidence static finding)
- Locations: `src/hash_table/bucket.rs:95`, `217–247` (`mark_removed`), `436–455` (`insert_entry`), `665–675` (`search_data_block`), `1187–1209` (byte read/write helpers), `1307–1413` (scalar/NEON/SSE2/AVX2 matching).
- Metadata stores fingerprints in `UnsafeCell<[u8; LEN]>`. Production lock-free readers create an `&[u8; LEN]` and scan ALL bytes, including currently unoccupied slots, before masking matches with the acquired validity bitmap. Writers write individual bytes during insertion and overwrite a live fingerprint with a removal epoch BEFORE publishing the removed bit.
- Interleaving: reader acquires bitmap; writer initializes another free slot's fingerprint (or overwrites a removed slot's fingerprint); reader scalar/vector load reads the same byte. Reader need not observe the release-store that publishes that change. Acquire/release on a DIFFERENT field does not order these accesses in every interleaving. `UnsafeCell` permits interior mutation but does not make unsynchronized non-atomic access race-free. SIMD still reads bytes later discarded by the bitmap.
- Also impacts primitive `HashIndex::read_sync/read_async`, which select `peek_with`; see `src/hash_index.rs:831,868`.
- The `cfg!(miri)` branch at bucket.rs:673 disables fingerprint filtering for INDEX, hiding this production behavior from Miri. The comment attributing this to Miri not understanding barriers is not a valid Rust data-race argument.
- Recommendation: atomic fingerprint representation for INDEX (per-byte AtomicU8 or atomically loaded packed words), or a fully proven immutable/per-generation design. SIMD must consume a local snapshot assembled via atomic loads, NOT directly read storage concurrently mutated atomically/non-atomically. Keep MAP/CACHE SIMD under bucket locks. Separate removal-epoch storage may simplify design but alone does not solve free-slot full-array scans. Stronger bitmap ordering or retrying after a racy load is NOT a fix.
- Validation: instrument production-equivalent accesses; collide reader/writer keys into one bucket, test insertion/removal/update and full/overflow buckets. Do not change algorithm under Miri to bypass the suspect access. No dynamic race report obtained in this review.

### C2 — P0: TreeIndex leaf split panic safety causes duplicate ownership/double drop (REPRODUCED)
- Locations: `src/tree_index/leaf_node.rs:571` (rollback unfreezes old leaf), `594–604` (snapshot copies), `669–674` (new leaves unfrozen BEFORE key comparison/insertion), `721–722` (single replacement variant). Destruction at `src/tree_index/leaf.rs:984–1006` drops copied values when the new leaf is unfrozen.
- New leaves contain bytewise snapshots of old keys/values. After new leaves are unfrozen, a user `Ord`/comparison panic can occur in `low_key_max < key` or in `Array::insert`. Rollback then unfreezes old target too. New temporary leaves and the still-reachable old leaf both own the same values. With owning values this can become use-after-free/double-free, not merely unexpected panic semantics. Single-replacement branch merits the same fix; only two-leaf case reproduced.
- Isolated external probe created at `/tmp/scc-code-review-20261113/{Cargo.toml,src/main.rs}` depending on workspace scc by path, run with `cargo run --offline --manifest-path /tmp/scc-code-review-20261113/Cargo.toml`.
- Probe inserts keys `(0..15).rev()` into TreeIndex. Key's Clone arms a deliberate Ord panic only once enabled for the 16th insertion. First split boundary clone arms panic, next comparison panics after both new leaves have been unfrozen. Values carry only usize indices with Drop incrementing static atomics, intentionally avoiding heap ownership/double-free in the probe. Catch panic, disable panic switch, observe 15 old entries still visible, drop tree and accelerate reclamation 10,000 times.
- Observed output: `caught panic: true`; `visible entries after panic: 15`; value drop counts `[2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1]`. All 15 pre-existing values dropped twice; new failed value once.
- Recommendation: explicit transactional ownership state/rollback; keep copied values non-owning until no user code can panic, or ensure rollback re-freezes temporary copies and preserves old ownership without discarding freshly inserted owned values. Simply moving unfreeze later requires carefully handling Array::insert rejecting frozen arrays. Audit other snapshot-transfer branches; do NOT assert all internal-node split branches are broken without reproductions.
- Existing extended OOM/panic tests mostly use ascending TreeIndex insertion, which can take the append optimization and miss this general leaf-split branch.

### C3 — P1: async hash resize migration leaks acquired target locks on cancellation (high-confidence static finding)
- Location: `src/hash_table.rs:915–960`, especially loop `934–938` and cleanup guard creation `947`.
- `relocate_bucket_async` awaits each target bucket lock, immediately `forget(writer)`, and only constructs the ExitGuard that unlocks target buckets AFTER the entire loop. During growth one old bucket maps to >=2 targets. If first target is acquired and later target acquisition suspends, dropping/canceling the future leaves earlier target locks permanently held. A panic before cleanup-guard creation has analogous risk.
- Higher-level rehashing ExitGuard restores metadata and old_writer Drop releases the old source, but neither tracks forgotten target Writers. Future operations on affected targets can hang; cancellation does not need a malicious key type.
- Recommendation: create cleanup before first acquisition, track precisely acquired prefix, and retain RAII ownership across awaits. Keep current array alive through cleanup even after AsyncGuard reset; do not reconstruct/unlock Writers for unacquired targets. Add cancellation tests at every Pending point during migration with 2+ destinations and assert subsequent locks/operations complete. No cancellation runtime reproduction performed here.

### C4 — P1/P2: unchecked allocation layout arithmetic can cause UB for extreme safe capacity requests (high-confidence static safety finding, not dynamically triggered)
- Location: `src/hash_table/bucket_array.rs:270–288`.
- `bucket_array_layout` multiplies `(array_len + 1) * size_of::<Bucket<...>>()` and calls `Layout::from_size_align_unchecked` without verifying size <= isize::MAX. `data_block_layout` multiplies element size by array_len without checked_mul, then invokes unchecked unwrap of Layout::from_size_align(...).ok().
- Count-only capacity clamping in alloc does not account for K/V byte size. Invalid Layout or None-to-unchecked-unwrap violates unsafe preconditions; release multiplication can wrap and produce underallocation. Debug integer panic is not a release safety guarantee.
- Recommendation: checked_add/checked_mul, checked Layout construction/Layout::array, enforce byte-size/isize bounds before allocator calls; propagate controlled allocation/capacity error or documented panic. Add boundary tests via arithmetic/layout helpers, avoiding genuine enormous allocations. Do not claim ordinary capacities are affected or that an OOM runtime probe demonstrated this.

### C5 — P2: intended periodic guard refresh never executes (confirmed arithmetic/code bug; reclamation/performance correctness)
- Locations: ALL FOUR `src/hash_table.rs:558,614,679,751`, in async/sync reader/writer iteration.
- Condition is `start_index % BUCKET_LEN * 2 == BUCKET_LEN - 1`; BUCKET_LEN = 32. Parsed as `(start_index % 32) * 2 == 31`, impossible because LHS is even. Thus intended AsyncGuard reset or Guard refresh never executes during large traversals, pinning epoch for the whole traversal and delaying reclamation globally; increases transient memory and reuse/overflow pressure under churn.
- Likely intended condition is `start_index % (BUCKET_LEN * 2) == BUCKET_LEN - 1`, but verify desired cadence.
- SAFETY WARNING: do NOT mechanically fix parentheses alone. Sync branch uses `drop(snapshot(&guard)); forget(Guard::new())` with references derived from old guard still in scope. Correct guard refresh must retain array lifetime via held bucket lock, reacquire protection, and not reuse stale guarded pointers. Prefer explicit mutable guard/lifetime structure. Async reset requires same pointer-validity discipline.
- Add traversal with concurrent removals/reclamation and check guard refresh actually runs, without making traversal snapshot guarantees it never promised.

### C6 — P2: concurrent Serde serialization can report a length inconsistent with emitted entries (conditional interoperability issue)
- Locations: `src/serde.rs:87,169,255,346,425`: all serializers call serialize_map/seq(Some(self.len())) and subsequently traverse a concurrently mutable container.
- `len` and traversal are not one atomic snapshot; inserts/removes can change emitted count. Definite-length binary serializers can reject output or create length-framed output inconsistent with emitted entries. JSON may ignore the length hint, so this is format-dependent. No serializer-specific runtime reproduction run.
- Recommendation: snapshot entries before emitting exact length, use None where supported, or document required external synchronization and concurrent serialization limitations. Do not promise all serializers support unknown length or coherent snapshots cheaply.

### C7 — validation blind spots (confirmed, not itself an additional proven runtime race)
- `src/hash_table/bucket.rs:1,6`, bucket_array.rs:5, hash_table.rs:10 and data_block.rs:3 use std atomics/UnsafeCell even with loom feature. `src/tests/models.rs:3` uses std AtomicUsize for assertion/drop counters. sdd/saa wrappers and some tree pointers/metadata ARE Loom-aware, but these fields are not fully modeled. Tree Array bitmap AtomicU32 is also std.
- Loom passing cannot prove schedules/visibility/data-race freedom for uninstrumented std fields. Miri disables suspect INDEX fingerprint scan (C1). Existing SIMD equivalence proptest checks functional matching, not concurrent access safety. No async cancel model found in examined model tests.
- Recommendation: cfg-switched atomics and tracked cells or reduced faithful models, deterministic comparison panic/drop-count regression tests (C2), cancellation lock-release tests (C3), resizing/removal/guard-reuse tests. Avoid unwinding inside GlobalAlloc: extended_tests/src/oom.rs allocator deliberately panics, which is outside GlobalAlloc's supported unwinding contract and should not be treated as a sound allocator failure simulation.

## 2. Recorded Criterion measurements and interpretation

Observed NEW mean estimates (ns unless stated), approximate:
- HashIndex peek (one Guard per timed batch): 8.26 ns; peek_with (per-operation Guard): 10.83 ns. Difference ~2.57 ns (~31% more latency for peek_with in these workloads).
- HashMap read_sync 11.00 ns (95% CI 10.95–11.05); read_async 23.79 ns (CI 21.19–26.63). Executor/API overhead included; noisy async result, not evidence of lock contention.
- HashCache get,saturated 10.13 ns; put,saturated 12.91 ns. GET BENCHMARK IS ALL MISSES (see B1).
- HashMap insert cold sync 33.98 ns, warmed/capacity-reserved sync 31.82 ns; cold async 35.81 ns, warmed async 31.92 ns. Warmed sync CI 29.36–34.33 overlaps cold sync 33.05–34.93: do not claim statistically established speedup.
- HashMap instrumented growth bounded batch (16,384 inserts + per-op timing): 988.54 microseconds, ~60.34 ns/insert INCLUDING timer overhead; not clean container cost or maximum latency.
- TreeIndex ascending sync insert (4,096): 103.21 microseconds (~25.20 ns/insert); descending sync 137.31 microseconds (~33.52 ns/insert), ~33% slower; ascending async 109.65 microseconds (~26.77 ns/insert).
- TreeIndex peek 17.84 ns; peek_long_key [u64;8] 24.40 ns.
- TreeIndex range 1 result forward 38.02 ns vs reverse 47.13 ns (~24% slower); 64 results forward 166.89 ns vs reverse 189.38 ns (~13.5% slower).
- HashIndex scan 16,384 entries: 25.737 microseconds (~1.57 ns/entry). TreeIndex scan 4,096 entries: 6.568 microseconds (~1.60 ns/entry). Raw total duration difference is almost entirely DIFFERENT scan sizes; no evidence of 4x worse HashIndex per-entry scan speed.
- Four-thread read batches of 65,536 ops: HashIndex hits 172.68 us / misses 141.20 us; HashMap hits 401.38 us / misses 478.27 us. Aggregate throughput ~379.5/464.1 Mops/s vs ~163.3/137.0 Mops/s respectively. Primitive HashIndex reads use lock-free peek_with; results apply to that path, not nonprimitive locked reads.
- SINGLE-thread mixed 90/10 read/write batches: HashIndex 727.50 us; HashMap 778.68 us per 65,536 ops. SINGLE-thread insert batches: HashIndex 201.75 us, HashMap 225.32 us per 16,384 ops, including allocation/destruction and len traversal.

### Benchmark correctness / coverage caveats
B1. `benches/hash_cache.rs:5–20` populates keys 0..256, then GET queries start at 256 and only increase, with no insertion in GET benchmark. These are exclusively absent keys. Rename miss benchmark, add guaranteed-resident hits/hot-key LRU promotion plus mixed distributions; assert hit counts outside timing. Current 10.13 ns result says nothing about hit promotion performance.
B2. `benches/hash_map.rs:44–96`: cold/warmed insertion count scales with Criterion iters, so container size, footprint, and resize history change with sample size (nonstationary). “Warmed up” only reserves capacity, not actual data-page touching/CPU cache warmup. Use bounded batched workloads at several fixed capacities, with explicit allocation/page-touch/hot-vs-cold variants.
B3. `benches/hash_map.rs:124–143`: per-insert Instant timings contaminate throughput, max_latency is only black_box'ed and not written to Criterion/sidecar. Criterion records aggregate batch estimates, NOT saved maximum/p99 resize latency. Add separate uninstrumented throughput and latency histogram/quantile report, optionally tag resize events.
B4. Mixed read/write and insert groups in `benches/hash_map.rs:~208–233` and `benches/hash_index.rs:~129–158` run on main thread. Only read_throughput uses worker threads. Add concurrent writer/update/remove workloads, thread-count sweeps, hot buckets/skew, and resizing bursts.
B5. Primitive u64/u64 workloads omit HashIndex/TreeIndex nonprimitive shared-lock path; add strings, owning values and realistic payloads. Include guard-per-op vs bounded guard-per-batch deliberately. Fresh instance insert groups measure construction/drop and O(n) len, not insertion alone.
B6. Criterion baselines lack standalone CPU/flags/source manifest; preserve named baseline and capture toolchain, flags, machine, commit, workload sizes and hit ratios alongside future comparisons. Existing artifacts should not be called a proven improvement/regression without controlled paired runs.
B7. Extended CSV `latency` is supplied by workload metrics, not evidence of a captured per-op tail-latency distribution; do not reinterpret it as p99. Results for Apple and Intel use different machines/flags; do not compare absolute numbers as identical experimental conditions.

## 3. Possible performance improvements, grounded in results but NOT measured fixes

P1. Amortize Guard creation in bounded read batches where API semantics allow it. peek vs peek_with 8.26 vs 10.83 ns motivates investigating per-op guard cost. Reuse Guard only for bounded batches; holding it indefinitely prevents reclamation and trades latency for memory. First make fingerprints race-free (C1); existing fast unsound path is not an acceptable benchmark target. Benchmark owning/nonprimitive paths separately.
P2. TreeIndex reverse traversal and descending insertion: measured 24% one-result reverse range penalty and 33% descending insert penalty motivate profiling `src/tree_index/leaf.rs` ArrayRevIter/RevIter and `src/tree_index/leaf_node.rs` approximate/split_insert. Consider mirrored descending append/prepend split heuristic, reduced rank-map rebuilds, fewer navigation/comparison retries and cached iterator metadata if safe. Existing append optimization specifically detects ascending ordered leaves (leaf_node.rs:581–647); verify mutation/range/link invariants and panic safety before adding a reverse counterpart.
P3. Resize latency: `REHASHING_UNIT_LEN = BUCKET_LEN * 2 = 64` old buckets per operation (`src/hash_table.rs:1484+`). Growing each source can involve >=2 destination locks. Experiment with smaller/adaptive migration work budgets, release locks between units, reuse known hashes, and presizing through with_capacity/reserve. Compare throughput, p99 latency, allocations, outstanding old arrays and skewed buckets. Fix cancellation cleanup (C3) and refresh bug (C5) first. Recorded growth aggregate currently cannot establish resize tail latency (B3).
P4. Overflow buckets/reclamation: linked overflow buckets hold only 4 entries and insertion scans chain; reserve_slots allocates individual links. Examine contiguous/chunked overflow storage, freelists, larger link size and storing/reusing computed hashes, measuring memory/cache impact and adversarial skew. INDEX tombstones and delayed epochs can amplify chain/allocation costs; fix C5 and quantify safe epoch reuse before tuning load factor. Do not reduce reclamation delay without proving reader safety.
P5. Read-only HashMap scaling: reader-lock metadata contention/cache-line bouncing is a plausible contributor to four-thread read gap vs lock-free HashIndex. Profile saa::Lock and bucket/cache-line layout and add thread/affinity/hot-bucket sweeps; compare more buckets/lower load factor, metadata separation and backoff. Do not remove synchronization from mutable HashMap values to emulate HashIndex. Ratios alone do not identify the bottleneck.
P6. Async fast paths: read_async ~23.79 ns vs read_sync 11 ns motivates inspecting uncontended path/guard creation, Future layout and executor bookkeeping. Benchmark poll/ready cost separately and add real suspension/contention; FuturesExecutor uncontended cost isn't scheduler scalability. Any future-size optimization that forgets RAII locks across await is unacceptable (C3).
P7. Scan optimization is lower priority: normalized HashIndex/TreeIndex full scans are both ~1.6 ns/entry for recorded workloads. Profile per-bucket bitmap snapshots/build_index and pointer chasing with SAME entry count, payload and load before pursuing speculative scan changes; do not use raw 25.7 vs 6.6 us as evidence of an algorithmic gap.
P8. High-thread scaling diagnostics using extended results: Apple at 12 threads: ReadHeavy Index/Map ~128.28/122.25 Mops/s; Exchange ~71.75/82.96; RapidGrow ~77.40/82.72. Intel Index ReadHeavy peaks 166.61 Mops/s at 36 threads then 132.21 at 48 (~21% drop). Intel RapidGrow Index peaks 145.91 at 44 then 78.26 at 48 (~46% drop); Map peaks 149.73 at 40 then 101.22 at 48 (~32% drop). This motivates repeated runs with pinning/NUMA controls, allocator stats, resize/reclamation traces, and separating physical cores from SMT. These single recorded curves are clues, not proof that any particular lock/allocator/epoch mechanism caused the decline. TreeIndex is far slower on unordered point-workload extended tests but provides ordered/range functionality, so comparisons are not feature-equivalent.

## Recommended next work order
1. Fix and regression-test C1 and reproduced C2 before performance claims.
2. Fix/test C3 cancellation cleanup and C4 checked layout arithmetic.
3. Fix C5 with explicit safe lifetime handling; decide Serde concurrent serialization contract (C6).
4. Improve Loom/Miri fidelity and deterministic panic/cancellation coverage (C7).
5. Correct benchmark labels/coverage and save latency/provenance; preserve current named baseline. Then benchmark targeted P1–P8 changes with controlled paired runs.
