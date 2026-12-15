# Reverse-ETL Performance Optimization Journey

**From parallel rebuilds to a 91-second cold start**

**Snapshot date:** 2026-12-15

**Scope:** the measured performance work on the RisingWave reverse-ETL demo, from the first parallel rebuild script through the final Dagster bytecode and watermark-state optimizations. This is a historical record of measurements and decisions, not a promise that every cold start will take 91 seconds.

## Executive summary

The journey improved three different kinds of latency:

1. **Ordinary and interactive syncs**
   - Moving sync jobs in-process reduced a no-op Delta sync from about **89s to 26s**.
   - The persistent interactive warm worker then reduced median `RUN_STARTING → RUN_START` from **9.241s to 0.183s** in the primed no-op A/B.
   - Median client launch-to-terminal time for that same workload fell from **25.156s to 13.405s**.

2. **Rebuilds and cold starts**
   - Folding reset, setup, seed, sync, and targets into one rebuild run reduced cold-start recovery from **223s to 137s**.
   - Lean definitions, source-state reuse, overlapping setup/ingestion, seed batching, snapshot prefetching, and producer creation each removed work or exposed parallelism.
   - Precompiled Python bytecode reduced the isolated five-launch probe from **14.652–15.148s to 8.067–8.300s** to `RUN_START`.
   - The final observed full cold start was **91s**, beating the earlier **103s** record by **12s (11.7%)**. All five rebuilds and all readiness gates succeeded.

3. **Watermark-state reads**
   - One-time Iceberg `OPTIMIZE` compaction reduced five state tables from **204 data files to 5**, preserving all **204 rows**.
   - Five concurrent state reads improved from **4.990s to 2.766s**, saving **2.224s (44.6%)**.
   - Compaction was kept outside startup; its **38.418s** maintenance cost is not part of the 91-second run.

The most important lesson is that **total cold-start time is not a controlled code benchmark**. It combines container readiness, Dagster worker launch, remote Databricks/Kafka/UC work, target readiness, and host conditions. Several changes improved their target metric while the total became worse because another phase slowed independently.

---

## 1. How the timings are measured

The scopes below are deliberately not interchangeable.

| Metric | Meaning |
|---|---|
| **Dagster launch** | `RUN_STARTING → RUN_START`, measured from Dagster events. |
| **Time to first step** | `RUN_START → first STEP_START`. |
| **Run body** | `RUN_START → RUN_SUCCESS`; includes the actual rebuild work. |
| **Sync step** | Duration of the `reverse_etl_<name>_to_kafka` step alone. |
| **Rebuild wrapper** | Wall time reported by `bin/3_rebuild_reverse_etl.sh` for all selected rebuilds in parallel. It includes launches, bodies, and polling overhead. |
| **Recovery** | Wall time reported by `bin/2_recover_demo_state.sh`; includes probes, rebuilds, and serving/readiness checks. |
| **Ready at** | Startup-script timestamp when Dagster and StarRocks are both ready. It includes the initial container-start phase; it is not just the duration of the readiness wait. |
| **Total cold start** | Final wall time reported by `bin/3_run_reverse_etl_demo.sh`, from a stopped demo to fully initialized and verified. |
| **Warm/default median** | Median over four alternating, already-primed no-op interactive Delta runs per mode. It does not measure cold rebuild throughput. |

Unless stated otherwise, numbers are seconds. A range covers the five syncs, not repeated runs. “Best” means the best retained observation, not a guaranteed or median result.

---

## 2. Chronology at a glance

| Date / commit | Optimization | Recorded result |
|---|---|---|
| **2026-10-11 — `b588407`** | Rebuilt independent syncs in parallel. | About **4 minutes → about 70s** when the script was introduced. |
| **2026-12-13 — `ef4853a`** | In-process sync jobs; parallel readiness waits; shorter health checks. | No-op Delta sync **~89s → ~26s**. |
| **2026-12-13 — `6f1b854`** | One rebuild job per sync instead of a reset/setup/first-sync chain. | Cold-start recovery **223s → 137s**. |
| **2026-12-14 — `b8187c9`** | Lean code location, compatible-state reuse, cleanup/ingestion overlap, stronger readiness gates. | Five definition imports **12.54s → 3.14s**; four-sync rebuild **53s → 45s**; a full cold start reached **103s**. |
| **2026-12-14 — `d56b262`** | Batched seeds, persistent readiness clients, cached tokens, faster polling, runtime upgrades. | Scripted Delta seed **7.1s → 2.45s**; subsequent Kafka polls **~1.9s → ~0.2s**. |
| **2026-12-14 — `1958260`** | Seed prefetch, warmer StarRocks consumption, reused snapshot/state sessions. | Controlled Delta rebuild **56.7s → 49.1s**; full cold Delta A/B **72.6s → 48.3s**. |
| **2026-12-14 — `8acad01`** | Library 0.2.22 creates the forced-snapshot Kafka producer earlier. | Modest warm improvement; best observed sequence ended at **38s body / 41s wrapper**, not a new historical body record. |
| **2026-12-14 — `98c1e26`** | Persistent warm worker for tagged interactive lean runs. | Median launch **9.241s → 0.183s** in the primed no-op A/B. |
| **2026-12-14 — `9f85233`** | Warm terminal-state and startup/recovery hardening. | Fresh-volume validation: **53s** five-rebuild wrapper and **58s** recovery. |
| **2026-12-14 — manual maintenance** | Benchmarked watermark reads and compacted the five Iceberg state tables. | Concurrent reads **4.990s → 2.766s**. |
| **2026-12-14 — `feb420e`** | Precompiled installed Python bytecode in the Dagster image; included the Dockerfile in rebuild hashing. | Five-import wall time **10.800s → 5.661s**; isolated launch probe **14.652–15.148s → 8.067–8.300s**. |
| **2026-12-14 — final observation** | Precompiled image, compacted state, favorable host and remote conditions. | **91s total**, **45s rebuild wrapper**, **48s recovery**, **1.542–1.620s** launches. |

The sections below explain which results were controlled, which were observational, and which experiments were rejected.

---

## 3. Phase 1 — Remove serial jobs and repeated interpreters

### 3.1 Parallel rebuilds — `b588407`

The first script rebuilt each sync sequentially within its own pipeline but ran independent syncs concurrently. The original documentation described the result as **about 70 seconds instead of about 4 minutes**.

This established the pattern used throughout the later work: independent syncs execute in parallel, while each sync's own correctness dependencies remain ordered.

### 3.2 In-process sync jobs — `ef4853a`

The default multiprocess path was spawning a fresh subprocess for individual steps. Each subprocess re-imported Dagster and the reverse-ETL library before doing roughly a second of actual work:

- Observed import overhead: **~15–27s per step**.
- No-op Delta sync, launch to terminal: **~89s → ~26s**.
- Reduction: **~63s (70.8%)**.

The named sync jobs switched to `in_process_executor`. Topic creation moved ahead of the sync so a deleted topic could self-heal. Dagster and StarRocks readiness waits also became parallel, and container health-check intervals were shortened.

**Important limitation:** `in_process_executor` removed per-step subprocesses, but each Dagster run still needed a fresh run worker. That remaining run-level launch cost became a later optimization target.

### 3.3 One rebuild run per sync — `6f1b854`

Reset, setup, and initial delivery previously formed a multi-run chain. The new rebuild graph placed the work in one in-process Dagster run:

```text
reset/teardown
  → table setup with an explicit pre-seed watermark baseline
  → topic
  → seed
  → delivering sync
  → targets and readiness
```

The explicit pre-seed baseline preserved first-run correctness while allowing the seed to precede the delivering sync. Fresh StarRocks Routine Loads pinned offset 0 so they could not skip those seed events.

- Cold-start recovery: **223s → 137s**.
- Reduction: **86s (38.6%)**.
- The separate recovery-phase first-sync round was eliminated.
- Only one run-worker import was needed per sync instead of one per run in the old chain.

The **137s** value is recovery time, not a whole-cold-start total.

---

## 4. Phase 2 — Lean startup, less remote work, and more overlap

### 4.1 Lean definitions and compatible-state reuse — `b8187c9`

The reverse-ETL-only startup stopped importing unrelated dbt, Jobotron, casino, and dashboard definitions. Compatible source tables and watermark state were reused rather than recreated. Independent cleanup was parallelized, and Kafka-target setup moved before the forced current-version snapshot so ingestion could overlap production.

Measured results:

- Five concurrent definition imports: **12.54s → 3.14s**, a **9.40s (75.0%)** reduction.
- Four-sync rebuild: **53s → 45s**.
- Delta rebuild in that validation: **39.7s**.
- Target-readiness checks: about **2s** in the favorable validation.
- A full cold start reached **103s**:
  - Containers/readiness ready at **43s**.
  - Five-rebuild wrapper: **56s**.
  - Recovery: **59s**.
  - Final setup: **1s**.
  - Cold Delta body: **50.5s**, with its snapshot still taking **16.3s**.

Exact target counts and zero JDBC lag remained mandatory. The optimization did not weaken readiness to obtain a lower number.

### 4.2 Seed batching and readiness-client reuse — `d56b262`

This change reduced statement and connection overhead:

- Combined demo `TRUNCATE` and `INSERT` work into one non-atomic SQL script while preserving the required commits.
- Skipped unused `dbt parse` work in the lean path.
- Reused cached 45-minute tokens and persistent Kafka/StarRocks readiness clients.
- Batched Kafka offset queries and changed readiness retry intervals to **250ms**.
- Upgraded supporting runtime images.

Measured results:

| Operation | Before | After |
|---|---:|---:|
| Scripted Delta seed | 7.1s | 2.45s |
| Subsequent Kafka readiness poll | ~1.9s | ~0.2s |
| StarRocks readiness poll | 0.3–0.45s | ~0.08s |
| Warm Delta check | ~42–44s before the combined improvements | 38s body / 41s wrapper |
| Delta initialization in two heavily loaded cold runs | 11.3s | 6.9s |

The upgraded lean startup also produced a **118s** total: **50s** readiness timestamp, **62s** rebuild wrapper, and **67s** recovery. This was slower than the earlier 103s record and reinforced that remote and host phases could outweigh local code gains.

### 4.3 Prefetch and warmer target consumption — `1958260`

The next change attacked waiting between setup and delivery:

- Prefetched seed SQL while table/JDBC/RisingWave setup was running.
- Library 0.2.21 reused the forced-snapshot Delta session and already-loaded Iceberg state table.
- StarRocks `max_batch_interval` changed from the default **10s** idle reschedule to **5s**.
- Cold Delta Routine Load received a **3s** consume window instead of **1s**, reducing aborted tasks against remote Kafka.

Controlled Delta rebuild:

| Metric | Before | After |
|---|---:|---:|
| Readiness | 11.7s | 2.3s |
| Total rebuild | 56.7s | 49.1s |

A repeat completed in **56.5s**, with **2.7s** readiness, demonstrating that the favorable 49.1s total was not guaranteed.

Full cold Delta A/B:

- Delta rebuild: **72.6s → 48.3s**, saving **24.3s (33.5%)**.
- Readiness: **20.8s → 3.0s**.
- Aborted Routine Load tasks: **3 → 0**.

Warm Delta subsequently reached **35s body / 39s wrapper**, versus the preceding **38s / 41s**.

A contrary experiment moved StarRocks after the snapshot. It was slower—**59.3s** total with **10.6s** readiness—and was reverted. This validated the overlap rather than assuming that every reordering helps.

### 4.4 Early producer creation — `8acad01`, library 0.2.22

A forced snapshot needs a Kafka producer. Library 0.2.22 creates it immediately after the topic check, allowing the TLS/SASL handshake to overlap:

- Iceberg state loading.
- Credential vending.
- Source-version reads.

Incremental no-op runs still avoid creating a producer unnecessarily.

Same-session warm Delta results, shown as **Dagster body / rebuild wrapper**:

| Library | Observations |
|---|---|
| 0.2.21 | 42/49s, 41/50s |
| 0.2.22 | 40/48s, 39/43s, 38/41s |

Four parallel rebuilds passed in **61s overall**: orders **38s**, CDF **40s**, Avro **43s**, Delta **44s**.

This was a modest improvement, not a new warm-body record; the historical best remained approximately **35.1s**. A separate **10s Delta head start** was tested and reverted: under heavier load it produced **201s/180s** cold totals and **78.6s/87.8s** Delta bodies.

---

## 5. Phase 3 — Persistent warm worker for interactive actions

### 5.1 Why another launch mechanism was needed

Even after jobs became in-process, an interactive click could sit in Dagster `STARTING` while `DefaultRunLauncher` created a fresh interpreter and imported the definitions. The warm-worker change introduced one preloaded worker for **tagged interactive runs in the lean reverse-ETL code location**.

It preserved Dagster run IDs, history, materializations, cost metadata, cancellation, and failure propagation. It did not bypass Dagster or call assets directly.

Scope was deliberately restricted:

- Interactive lean-demo runs can use the warm worker.
- Startup recovery, rebuild scripts, schedules, untagged runs, and the full code location retain the default launcher.
- The worker executes runs serially.
- A claimed interrupted run is failed or canceled rather than blindly replayed.

### 5.2 Primed no-op A/B — `98c1e26`

Four alternating no-op Delta runs per mode produced these medians:

| Metric | Default worker | Warm worker | Reduction |
|---|---:|---:|---:|
| `RUN_STARTING → RUN_START` | 9.241s | 0.183s | 9.058s (98.0%) |
| `RUN_STARTING → first STEP_START` | 9.444s | 0.355s | 9.089s (96.2%) |
| Client launch → terminal | 25.156s | 13.405s | 11.751s (46.7%) |

On the real port-4002 UI path, the request was acknowledged in **0.285s**, with **0.089s** to `RUN_START` in the observed ready-worker case.

Four ordinary untagged parallel rebuilds also passed in **71s** with readiness gates intact. That was a non-regression check for the default path, not evidence that the warm worker accelerates cold rebuilds.

### 5.3 Reliability hardening — `9f85233`

The follow-up change preserved the optimization safely:

- Mirrored terminal Dagster states into the warm worker's bookkeeping.
- Serialized first-time Dagster SQLite initialization with a volume-backed `fcntl` lock.
- Made recovery and repository-loading failures explicit instead of printing a misleading successful total.

Fresh-volume validation completed with a **53s** five-rebuild wrapper and **58s** recovery.

### 5.4 The warm worker was not the cold-start regression

A cold-start A/B with the warm worker disabled and enabled showed nearly identical rebuild infrastructure timings:

| Metric | Warm disabled | Warm enabled |
|---|---:|---:|
| Total startup | 149s | 157s |
| Ready at | 54s | 61s |
| Rebuild wrapper | 87s | 86s |
| Recovery | 94s | 94s |
| Dagster launches | 17.169–17.503s | 17.001–17.415s |

Startup rebuilds are untagged and therefore used cold workers in both modes. The **8s** total difference came from other phases, while recovery was identical. The idle warm worker was not the cause of the ~17s launches.

---

## 6. Phase 4 — Watermark-state read optimization

### 6.1 The original read path

`IcebergSyncState.read()` loaded the state table, selected rows for the current `sync_name`, and sorted them in Python to find the latest watermark. Broader source-identity history remained necessary for the rename/rebaseline guard when the current key had no watermark.

The goal was to reduce this latency without weakening replay or identity correctness.

### 6.2 Pushdown and SQL alternatives

| Approach | Before | After | Gain | Decision |
|---|---:|---:|---:|---|
| Iceberg filter/projection pushdown, concurrent median | 4.926s | 4.890s | 0.036s (0.7%) | Not useful; small-file overhead dominated. |
| SQL latest-row read, warm warehouse comparison | 4.990s | 0.967s | 4.023s (80.6%) | Not adopted as the default; it added warehouse dependency and cold-start exposure. |

Warehouse probes explained the concern:

- Warm `SELECT 1`: **0.890–1.138s**.
- One post-idle statement: **5.774s**.
- One instrumented query: **0.573s** submission plus **0.298s** one-row result fetch.

A hybrid SQL path remained an option, but manual compaction offered a simpler gain without changing watermark semantics or adding a runtime dependency.

### 6.3 One-time Iceberg `OPTIMIZE`

All five demo-owned state tables were compacted while Dagster was idle:

| State table | Files before | Files after | Rows preserved | OPTIMIZE time |
|---|---:|---:|---:|---:|
| Delta | 81 | 1 | 81 | 14.614s |
| Avro | 40 | 1 | 40 | 7.201s |
| CDF | 42 | 1 | 42 | 6.544s |
| Orders | 40 | 1 | 40 | 6.556s |
| Company | 1 | 1 | 1 | 3.503s |
| **Total** | **204** | **5** | **204** | **38.418s** |

Every complete-row fingerprint matched before and after. `VACUUM` and Predictive Optimization were excluded from the experiment.

Read results:

| Measurement | Before | After | Improvement |
|---|---:|---:|---:|
| Five concurrent reads | 4.990s | 2.766s | **2.224s (44.6%)** |
| Delta sequential median | 2.199s | 1.297s | 0.902s (41.0%) |
| Avro sequential median | 1.220s | 0.822s | 0.398s (32.6%) |
| CDF sequential median | 1.200s | 0.938s | 0.262s (21.8%) |
| Orders sequential median | 1.193s | 0.823s | 0.370s (31.0%) |
| Company | Already one file | Effectively unchanged | Not material |

No compaction automation was added to startup. Running a **~38.4s** maintenance pass on every launch would have erased the benefit. Occasional maintenance outside startup remains the appropriate model.

---

## 7. Phase 5 — Cold-start variance and the real root cause

### 7.1 Why the record kept moving

The following timeline retains successful measurements even when they were slower. Dashes mean the phase value was not retained in the summarized artifact, not that it was zero.

| Observation | Total | Ready at | Rebuild wrapper | Recovery | Dagster launch range | Other retained timing |
|---|---:|---:|---:|---:|---:|---|
| Lean-start validation, early 103s record | 103s | 43s | 56s | 59s | — | Cold Delta body 50.5s |
| Upgraded lean startup | 118s | 50s | 62s | 67s | — | — |
| Later user-run 103s record | 103s | 45s | 52s | 57s | — | Script run durations 34–46s |
| Subsequent slow user run | 158s | 50s | 101s | 106s | — | Script run durations 57–89s |
| After Docker cleanup + OrbStack restart | 105s | 43s | 57s | 61s | **4.500–4.706s** | Bodies 39.634–51.315s |
| After watermark compaction | 161s | 73s | — | — | **15.970–16.378s** | Bodies 43.527–61.883s |
| After another OrbStack restart | 151s | — | — | — | **16.930–17.412s** | Bodies 41.121–59.064s |
| After 0B cleanup + restart | 134s | 45s | 82s | — | **11.198–11.630s** | Bodies 46.101–68.675s |
| First real precompiled-image cold start | 141s | 58s | 74s | — | **5.990–6.439s** | Bodies 42.300–66.231s |
| **Final user-run record** | **91s** | **43s** | **45s** | **48s** | **1.542–1.620s** | **Bodies 31.379–41.920s** |

Key conclusions:

- The 103s record was real, but its favorable conditions were not consistently reproducible.
- The 105s run restored fast **4.5–4.7s** launches with the same code after cleanup/restart, yet still missed the record by 2s.
- Watermark compaction produced a real direct-read gain, but the next total was **161s** because readiness and launches dominated.
- An OrbStack restart did not reliably restore fast launches.
- A later cleanup reclaimed **0B**; cleanup itself could not explain the remaining changes.
- The first precompiled run improved launches and wrapper while the total worsened from **134s to 141s** because the ready-at timestamp moved from **45s to 58s** and remote work varied.

### 7.2 Ruling out the obvious explanations

A no-op launch probe compared old and current images and the native host:

- Old uncompiled image launches were approximately **19s**.
- Current uncompiled image launches were approximately **16s**.
- Both images and the host were ARM64; Rosetta/x86 emulation was not the cause.
- Native and container pure-Python CPU performance was similar.
- Docker CPU quota throttling, container OOM, macOS low-power mode, and recorded thermal warnings were ruled out.
- Native thread caps did not fix the issue.
- The old image was slow too, so this was not a regression unique to the current dependency set.

### 7.3 Missing bytecode was the reproducible defect

The container's root-owned virtual environment contained:

- **810 Dagster `.py` files**.
- **Zero Dagster `.pyc` files** before precompilation.
- A site-packages directory not writable by the run worker.

Every fresh run worker therefore had to compile imported Python modules again. Five parallel startup rebuilds multiplied that work.

The import and launch probes measured:

| Benchmark | Uncompiled | Precompiled probe | Improvement |
|---|---:|---:|---:|
| Five parallel lean-definition imports, wall time | 10.800s | 5.661s | **5.139s (47.6%)** |
| Five parallel imports, CPU time | 49.36s | 25.99s | 23.37s (47.3%) |
| Isolated launch to `RUN_START` | 14.652–15.148s | 8.067–8.300s | Approximately 6.6–6.8s |

For context, native macOS took **2.108s** for one import and **5.028s** for five parallel imports. The precompiled container's **5.661s** was therefore close to the native parallel result.

The probe generated **810 Dagster `.pyc` files** and **18,071 `.pyc` files** across site-packages.

### 7.4 Permanent fix — `feb420e`

`Dockerfile.dagster` now precompiles site-packages immediately after `uv sync` and before switching to the unprivileged Dagster user. `bin/1_up.sh` includes the Dockerfile and baked runtime files in image rebuild hashing so this layer cannot silently become stale.

Real-image validation:

- Four standard rebuilds: **51s wrapper**.
- Launches: **5.150–5.340s**.
- Bodies: **40.151–44.926s**.
- First five-rebuild cold start with the image: launches improved from the preceding **11.198–11.630s** to **5.990–6.439s**.
- Rebuild wrapper improved from **82s to 74s**.

The **141s** total in that first run was not evidence against the fix: the direct launch and wrapper metrics improved while readiness and remote work became slower.

The full image build could not resolve Docker Hub metadata over VPN, so the same compile step was applied incrementally to the existing local ARM64 image without network access. The Dockerfile contains the permanent build path for subsequent normal rebuilds.

---

## 8. Final result — the 91-second cold start

### 8.1 End-to-end timeline

The final user-run log gives the following phase boundaries:

| Startup clock | Phase | Duration / result |
|---|---|---|
| **0–39s** | Start demo containers and StarRocks serving stack | 39s before the parallel readiness phase. |
| **39–43s** | Dagster and StarRocks readiness in parallel | Dagster ready at 39s; StarRocks ready at 43s. |
| **43–91s** | Full demo-state recovery | **48s**, including probes, rebuilds, and serving checks. |
| Within recovery | Five parallel rebuilds | **45s wrapper**; all five succeeded. |
| **At 91s** | Final CloudBeaver setup | Completed within the final second. |
| **Final** | Fully initialized demo | **91s total**. |

This is why “ready at 43s” must not be interpreted as a standalone 43-second readiness wait: the first 39s was container startup, followed by approximately 4s in the parallel readiness phase.

### 8.2 Per-sync Dagster timings

| Sync | Launch | `RUN_START` to first step | Run body | Sync step |
|---|---:|---:|---:|---:|
| Avro | 1.552s | 0.111s | 36.944s | 13.156s |
| CDF | 1.542s | 0.098s | 31.379s | 12.957s |
| Company | 1.614s | 0.084s | 35.478s | 9.952s |
| Delta | 1.555s | 0.115s | 41.920s | 15.641s |
| Orders | 1.620s | 0.094s | 32.716s | 12.123s |
| **Range** | **1.542–1.620s** | **0.084–0.115s** | **31.379–41.920s** | **9.952–15.641s** |

The rebuild script's rounded run durations were CDF **31s**, orders **33s**, company **35s**, Avro **37s**, and Delta **42s**.

### 8.3 Comparison with the earlier user-run 103s record

| Metric | Earlier 103s run | Final 91s run | Change |
|---|---:|---:|---:|
| Ready at | 45s | 43s | 2s earlier |
| Rebuild wrapper | 52s | 45s | **7s faster** |
| Recovery | 57s | 48s | **9s faster** |
| Total startup | 103s | 91s | **12s faster (11.7%)** |
| Rounded per-run durations | 34–46s | 31–42s | Shorter at both ends |

The final observation combined the committed optimizations with favorable host/cache and remote-service conditions. It is not an isolated precompilation A/B, and it should not be presented as a guaranteed 12s saving on every machine or every run.

---

## 9. What was retained, reverted, or left for later

### Retained

- Parallel independent rebuilds.
- In-process named sync/rebuild/target jobs.
- One rebuild run per sync with an explicit pre-seed watermark baseline.
- Lean reverse-ETL definitions.
- Compatible source/state reuse.
- Overlapped target ingestion and forced snapshots.
- Batched seeds, cached tokens, persistent readiness clients, and faster polling.
- Seed prefetch and reused snapshot/state sessions in library 0.2.21.
- Early forced-snapshot producer creation in library 0.2.22.
- Persistent warm worker for tagged interactive lean runs.
- Startup locking, terminal-state handling, and explicit failure propagation.
- One-time watermark-state compaction outside startup.
- Image-build Python bytecode precompilation and Dockerfile-aware rebuild hashing.

### Tested but rejected or not adopted

- **Iceberg filter/projection alone:** only **0.7%** concurrent-read improvement.
- **Default SQL latest-row watermark reads:** fast with a warm warehouse, but introduced warehouse dependency and cold-start risk.
- **Moving StarRocks after the snapshot:** **59.3s** and **10.6s** readiness in the adverse comparison; reverted.
- **A separate 10s Delta head start:** slower under load; reverted.
- **Repeated Docker cleanup or OrbStack restarts as a fix:** not reliably reproducible; a later cleanup reclaimed 0B.
- **Automatic compaction during startup:** rejected because the one-time pass itself took **38.418s**.

### Remaining ideas, not part of the measured result

- Prewarm the SQL warehouse during the existing container-readiness window to hide cold statement latency.
- Use inline results for small Databricks SQL responses where appropriate; the measured one-row external-link fetch contributed **0.298s** in one instrumented query.
- Consider a hybrid SQL watermark read only with explicit cold-start and warehouse-unavailable behavior.
- Schedule occasional watermark-table maintenance outside startup if small files accumulate again.

None of these remaining ideas is included in the 91-second claim.

---

## 10. Correctness and verification retained throughout

Performance work did not replace correctness gates with a faster but less reliable startup:

- The one-run rebuild preserved pre-seed watermark semantics and seed delivery.
- Fresh StarRocks Routine Loads used offset 0 so seed events were not skipped.
- Exact target counts, zero JDBC lag, caught-up StarRocks loads, and serving readiness remained required.
- Watermark compaction preserved every row fingerprint.
- All five runs in the retained cold-start event summaries succeeded.
- The final bytecode change passed **919 tests**, with **4 skipped**, **2 deselected**, and **1 expected xfail**.
- Focused warm/startup tests: **21 passed**.
- Relevant mutation harness: **12/12 mutations caught**.
- Startup/repository failures were made explicit rather than hidden behind a green total.

Implementation and final documentation were committed as **`feb420e` — `perf(dagster): precompile cold-run Python bytecode`**. The warm-worker implementation was introduced in **`98c1e26`** and hardened in **`9f85233`**.

---

## 11. Measurement sources

### Committed documentation

- `docs/poc/REVERSE_ETL_CODE_WALKTHROUGH.md`
- `docs/poc/REVERSE_ETL_LIVE_DEMO.md`
- `notebooklm/reverse_etl_technical_design.md`
- Git history for the commits listed in the chronology.

### Retained local measurement artifacts

These are measurement inputs, not runtime documentation and not committed demo assets:

- `logs/reverse-etl-ab-w42McY/comparison.json` — warm-worker disabled/enabled cold-start comparison.
- `logs/launch-probe/root-cause-summary.json` — bytecode counts, import/launch probes, warehouse probes, and ruled-out causes.
- `logs/precompile-build-context/rebuild-results.json` — real optimized-image four-rebuild validation.
- `logs/cold-start-after-restart-H9p8gJ/event-summary.json` — 4.500–4.706s launch observation.
- `logs/cold-start-after-compaction-jbp2l6f6/measurement.json` and `event-summary.json`.
- `logs/cold-start-after-orbstack-restart-ZwqVYO/measurement.json` and `event-summary.json`.
- `logs/cold-start-after-space-cleanup-RaBvuv/measurement.json` and `event-summary.json`.
- `logs/cold-start-precompiled-6DMr1n/measurement.json` and `event-summary.json`.
- `logs/cold-start-record-91s/event-summary.json` — final per-sync launch, first-step, body, and sync-step timings.

## Final takeaway

The durable speedup did not come from one restart or one large rewrite. It came from removing repeated work at each layer:

```text
parallel independent rebuilds
  → fewer Dagster runs
  → fewer interpreters per run
  → leaner imports
  → precompiled dependencies
  → a preloaded worker for interactive runs
  → overlapped remote setup and delivery
  → fewer watermark-state files
```

The **91s** record is the favorable end-to-end observation. The more durable engineering evidence is the set of direct improvements behind it: **89s → 26s** no-op sync before the warm worker, **9.241s → 0.183s** interactive warm launch, **10.800s → 5.661s** parallel imports after precompilation, and **4.990s → 2.766s** concurrent watermark reads after compaction.
