# Cephadm agent scale regression — context

This document covers the cephadm-agent test modules in this directory:
the tier2 functional suite (PR366 backport coverage, below) and the scale
regression / single-burst suites (which measure agent behavior — host add,
agent up, mgr failover retarget, restart, registry auth, monitoring,
cert-store size — while the cluster is busy with **other protocols**;
OSD count intentionally modest).

## Cluster shape

| | DMFG regression | Dedicated pipeline | Smoke |
|---|---|---|---|
| OSD hosts | 40 bring-up + 10 expand (~50) | 100 bring-up + 50 expand (151 cluster nodes) | 5 + 3 |
| OSDs | ~80 + ~20 (2 volumes/host) | 500 + 250 (5 volumes/host) | ~8 + ~4 |
| RGW daemons | 16 | 16 | 2 |
| NFS clusters | 8 (distinct ports) | 8 | 1 |
| MDS | 8 on `ceph fs volume` `agent-scale` | 8 | 2 |
| VMs | 52 | 152 (151 cluster + 1 client) | 10 |

DMFG regression conf: `conf/<release>/cephadm/1admin-51node-1client-agent-scale-ibmc.yaml`
with `suites/<release>/cephadm/tier3-cephadm-agent-scale-regression.yaml`.

Dedicated pipeline conf: `conf/<release>/cephadm/1admin-151node-1client-agent-scale-ibmc.yaml`
with `suites/<release>/cephadm/tier3-cephadm-agent-scale-regression-151.yaml`.
That job is separate so the 152 VMs are not created beside the other DMFG suites.
It runs in `vpc-scale-tokyo` (`conf/ibmc/vpc-scale-tokyo.yaml`): Tokyo region
`jp-tok`, zones `jp-tok-1`, `jp-tok-2`, and `jp-tok-3` (one zone per run,
subnet `sn-jp-tok-N-rack-1-ceph`), SSH key
`ci-user-rsa-fips`. Pass `--custom-config ibmc_vpc=vpc-scale-tokyo`.

`allow_fewer_hosts: true` scales the host/OSD targets down when the lab conf
is smaller. TC1 is the only case with `abort-on-fail`. TC7 (firewall) stays
in the tier2 communication suite.

TC2 and TC5 (mgr failover / failover loop) also **time `cephadm check-host`**
after each failover — TC2 on the new active mgr host plus a sample of agent
hosts (`check_host_sample`, default 3), TC5 on the new active mgr host per
round — via `time_check_host_on_nodes()` in `scale_helpers.py`.

## Single-burst scale suites (249 / 591 nodes)

`suites/<release>/scale/agent/tier3-cephadm-agent-scale-{249,591}.yaml` with
`conf/<release>/scale/agent/{249,591}-node-agent-scale.yaml` (3 zones; see the
conf headers for the per-zone shape). One scenario, two sizes — the 591
layout is RGW-only (`mds_count`/`nfs_clusters` are 0, so TC-B2 skips the
MDS/NFS deployments, and per-zone haproxy fronts the RGW daemons):

- **TC-B1** `test_agent_scale_burst_deploy.py` — ALL non-client hosts added
  with ONE `ceph orch apply -i` host spec (single burst, labels derived from
  conf roles + zone), then mon/mgr (one pair per zone), OSD drivegroup
  (`label: osd`, all devices) and the monitoring stack. Waits/times
  host-add→online, →agents running, →OSDs up. **Pre-burst config**
  (`apply_pre_burst_config`, runs before the host add, knobs
  `mon_config_key_max_entry_size` default 262144 / `mgr_log_to_file`
  default true): the cephadm host-inventory blob for a 543-host fleet
  exceeds the mon's 64 KiB `mon_config_key_max_entry_size` default — the
  mon rejects the write with EFBIG and the excess hosts are never
  persisted, so the next mgr restart flags their daemons stray (run-591:
  77 hosts); and the mgr is switched to file logging
  (`log_to_file true`, `log_to_stderr/log_to_journald false` →
  /var/log/ceph/<fsid>/mgr-*.log) because journald rate-limits the
  fleet-scale stderr stream. Both go through the central config store, so
  the per-zone mons/mgrs deployed later inherit them; both are
  best-effort on older baselines.
- **TC-B2** `test_agent_scale_burst_services.py` — CephFS + 36 MDS with
  `max_mds 18` + `allow_standby_replay` so half the daemons are `up:active`
  and half `up:standby-replay`; RGW behind an explicit realm/zone whose
  default placement writes bucket data into an **EC k=2 m=2 pool with
  `fast_read` (fastEC 2+2)**; 5 NFS clusters, each single daemon pinned to
  one zone (round-robin zone-1/2/3), each exporting its own subvolume.
  The per-zone haproxy deploy (`deploy_haproxy`) **opens the rgw port in
  firewalld** on the balancer VMs (`open_firewall_port` — those VMs are
  never added to ceph orch, so nothing else manages their firewall; the
  stock RHEL image allows only ssh) and the serving gate probes the
  balancer's external address **from a client in the same zone** — the
  old in-place 127.0.0.1 probe passed while firewalld blocked every
  client, and TC-B3 died on EndpointConnectionError (run-591).
- **TC-B3** `test_agent_scale_burst_fill.py` — clients split half RGW / half
  NFS per zone (deterministic allocation from the conf). Fill via S3 PUTs
  (fastEC pool) and NFS file writes until `ceph df` shows ~20% raw used
  (~10% stored at EC 2+2), then every client flips to a 70% read / 30%
  write mix and keeps running (nohup + mode-file control) for the rest of
  the suite. boto3 is installed for S3; without it the rgw clients fall
  back to a `rados` transport against the EC pool.
- **TC-B5** `test_agent_scale_burst_mgr_failover.py` — `ceph mgr fail` while
  the client IO runs: waits for the new active mgr, checks agent status
  post-failover (N/N daemons running, a zone-spread sample of agents
  retargeted to the new mgr IP via their agent.json, CEPHADM_AGENT_DOWN
  clears within `agent_down_clear_timeout`), then **times
  `cephadm check-host`** on the new active mgr host plus one osd host per
  zone (`check_host_per_zone`) — the host-management path cost after the
  failover. Runs between TC-B3 and TC-B4 so the failover happens under IO.
- **TC-B6** `test_agent_scale_burst_restart_storm.py` — fleet agent restart
  storm (PR366 coverage-gap to-do 16): `systemctl restart` of the agent on
  a zone-spread ~`restart_storm_percent` (default 10%) of the fleet in
  parallel batches (`restart_storm_batch`) while the IO runs. Gates: N/N
  agents running again within `restart_storm_converge_timeout`,
  CEPHADM_AGENT_DOWN (raised by the storm, recorded by the monitor — the
  case itself runs with the suite's agent-down gate off) clears within
  `agent_down_clear_timeout`, every restarted agent still targets the
  active mgr in agent.json (retarget must survive a restart), and the
  B8 orch-ps version gate passes post-storm. agent-stats first/last
  deltas (reports resumed, ack-fanout) are reported as evidence.
- **TC-B4** `test_agent_scale_burst_steady.py` — soaks under that IO with
  the three suite-wide monitor threads (active mgr RSS via
  `BackgroundMonitor`; every orchestration op timed via
  `OrchestrationTimer`, plus orch probes under IO; `ceph cephadm
  agent-stats` sampled via `AgentStatsSampler` — reports/pacing/request
  latency/persistence/http-pool/ack+config-push fan-out, with soak-window
  bookends), then stops the workers and enforces the final gates: no
  `CEPHADM_AGENT_DOWN`, MDS still 18+18, observed read ratio within
  tolerance of 70/30, per-client error budget, agent reports still flowing
  with every host reporting. TC-B1/TC-B2 also take one-shot agent-stats
  snapshots at their key moments (pacing + unique hosts after the burst;
  config-push fan-out after the service wave). `agent-stats` budget gates
  (`agent_stats_max_bad_metadata` / `agent_stats_max_handler_errors`,
  0 = report only) run in the shared harness; builds without the CLI are
  tolerated (`available: false` in the artifacts).
  **agent-stats re-measure:** the harness (`run_burst_case`) runs
  `ceph cephadm agent-stats reset` at the start of every case
  (`AgentStatsSampler.reset`), so each case's first→last deltas measure
  that case alone instead of cumulative-since-mgr-start counters.
  Builds without the reset subcommand keep the cumulative window
  (warned once, sampling continues).

  **Deadline-aware soak:** the job wrapper SIGINTs run.py at a wall-clock
  budget (test9: ~2h15m — the interrupt landed 43:55 into the 60-min soak
  and TC-B4 lost its entire final phase). `clamp_soak_duration`
  (scale_burst_ops) anchors the suite start on the active
  `/tmp/cephci-run-*` dir's oldest top-level file and shrinks the soak to
  `suite_time_budget_sec` minus `soak_gate_reserve_sec` (reserved for
  stop+gates+report) so TC-B4 always completes post-TC-B5. Falls back to
  the configured `soak_duration` when no anchor/budget exists; fails
  loudly (configurable `soak_min_duration` floor) when the budget is
  already exhausted before the soak starts.
  **Capacity governor:** the steady 70/30 profile is net-growth (every
  write creates a new object), and nothing used to watch capacity —
  test9 wrote past the 20% fill target to ~36% raw, filling one 16 GiB
  OSD and 11 pools (incl. `.mgr`) and wedging a PG in recovery_toofull
  while the suite kept hammering. `check_capacity`
  (scale_burst_ops, `capacity_guard`) combines per-OSD health warnings
  (OSD_NEARFULL/BACKFILLFULL — already sampled every 30 s by the
  BackgroundMonitor; imbalance-sensitive) with a deterministic
  `steady_max_raw_percent` global backstop. WARN-class → end the soak
  early, stop IO, run the gates and PASS with a `capacity_stop` note;
  ERR-class (OSD_FULL/POOL_FULL/PG_RECOVERY_FULL) → same but fails TC-B4
  (`fail_on_capacity_exhaustion`).

**mgr RSS spike -> py-spy capture:** when an RSS sample is
`mgr_rss_spike_threshold_pct` (default 20%) above the lowest sample seen so
far in the case, the RSS monitor thread captures stack evidence on the
active mgr host — `py-spy dump --pid <mgr pid>` plus
`py-spy record --pid <mgr pid> --gil -d 60 -o gil.svg` — and copies both
into the CephCI log dir (`mgr_pyspy_<host>_*`). Captures run in their own
thread, are rate-limited (cooldown + max captures) and are best effort
(py-spy is installed on the mgr host when missing; failures are recorded in
the `mgr_rss_spike_captures` artifacts rather than failing the run). The
mgr runs containerized under cephadm; py-spy attaches from the host as
root, which works for podman-managed containers since the process is
visible in the host PID namespace.

Shared logic lives in `cephadm_agent/utils/scale_burst_ops.py`; the
client-side worker pushed to each client is
`cephadm_agent/utils/client_io_worker.py` (stdlib-only; boto3 only for the
s3 transport). Pure-logic coverage (labels/spec, client allocation, worker
state machine) is in `unittests/ceph/test_agent_scale_burst.py`; the stats
v2 blocks (per-op latency percentiles, error taxonomy) are covered in
`unittests/ceph/test_client_io_worker_stats.py`.

Worker stats JSON is version 2: alongside the v1 op/byte counters it
carries a `latency` block (per op type read/write/delete/list: rolling
p50/p95/p99 over the last `latency_ring_size` samples plus a lifetime
log-bucket histogram — every op attempt is timed, failed ones included, so
a timeout shows up in p99 instead of being averaged away) and an
`error_stats` block (per-class counters timeout/conn_refused/auth/
client_error/server_error/other plus a last-N detail ring). The v1 keys
(`errors`, `last_error`) are kept — `errors` mirrors `error_stats.total` —
so existing gate/report readers work unchanged. These blocks are the
contract for the workload-ladder percentiles and the A2 soak collector.

Concurrency (`concurrency` config key, default 1, recorded in stats): N op
threads run the fill/steady loops while the main thread stays the director
(mode file, apply-once overrides, stats flush) — the mode-file contract and
the v1 stats keys behave identically at any concurrency, and `concurrency=1`
keeps the serial ordering guarantees (exact fill limits, no read/delete
races). The s3 transport sizes its boto3 pool to match and disables SDK
retries (`max_attempts=0` — one total attempt; botocore's standard mode
normalizes the RGW suite's `max_attempts=1` to two total attempts, i.e. one
hidden retry), so every attempt surfaces once in the latency/error stats.
Above 1: fill limits may
overshoot by up to one object per thread, and a racing read can surface a
just-deleted object as NoSuchKey — documented semantics, not bugs.

Workload profile knobs (worker config JSON; the steady-mix ones are also
mode-file directives): `shared_read_target`/`shared_read_size` (G6
hot-object mode — every steady read hits one shared large object,
provisioned at init if missing, counted in `steady_ops_read_hot`);
`list=<ratio>` in the mode file with `list_prefix`/`list_delimiter`/
`list_cap` config (G7 listing ops — streaming, never materialized, timed
under the `list` op type, counted in `steady_ops_list`/`
`steady_list_entries`); `burst=<on>/<off>` in the mode file (per-op-thread
duty cycle, gaps-register item 4 — both halves required; a one-sided
`burst=<on>` is ignored, never half-applied); `it=<n>` in the mode file
(ladder iteration tag — parsed but inert; it makes each iteration's raw
line distinct so the apply-once contract re-applies `reset` per
iteration); `access_skew_alpha` (Pareto rank-skew
over the read index, 1.0 = uniform, ~7 ≈ 80/20); large payloads (> 64 KiB)
repeat a 1 MiB seed block with a per-op salt instead of `os.urandom` per
op (A1.5 — 64 MiB streams stay cheap; payloads are compressible, no shape
enables pool compression). The suite-side T9 pin
(`check_transport_pinned` in scale_burst_ops — set `perf_ladder: true`
in the worker config, or suite-level `scale.perf_ladder`, which the
TC-B3 pass-through maps into it) refuses the rados fallback at deploy
time — perf ladders must run s3/nfs.

### client_io_worker architecture and workflow

The worker is a single stdlib-only file (boto3 only for the s3 transport)
pushed to each client by `push_worker_script` and run under `nohup` —
one file, one config JSON, no broker, no daemon beyond the process
itself. Everything below is enforced by
`unittests/ceph/test_client_io_worker_stats.py` and the worker
state-machine tests in `test_agent_scale_burst.py`.

Process model (concurrency = N op threads, default 1):

```
            mode file (plain text, suite-written, last-value-wins)
                          │  poll every 0.2 s
                          ▼
   ┌─────────────── MAIN THREAD = director ───────────────┐
   │  read_directives → apply-once knob overrides         │
   │  (fill_delta / read= / delete= / list= / burst=)     │
   │  knobs are rebound BEFORE the mode, so no op thread  │
   │  can run a new mode with the previous step's mix     │
   │  stats flush every stats_interval (atomic json.dump) │
   └──────────────┬───────────────────────────────────────┘
                  │ mode / fill_limit / ratios (GIL-atomic rebinds)
                  ▼ stop_event
   ┌──────────── N op threads (daemon) ───────────────────┐
   │  each: own random.Random, own burst duty-cycle state │
   │  fill_unit / steady_unit → timed_op(store.*)         │
   │  per-thread 1 s backoff on op errors                 │
   └──────────────┬───────────────────────────────────────┘
                  │ timed samples + classified errors
                  ▼
   OpLatencyStats (ring + log2 buckets)   ErrorStats (classes + ring)
   thread-safe via internal locks; flushed into stats.json by the director
```

Control plane = the mode file. Poll-based and last-value-wins by design:
a worker that dies and restarts mid-soak re-reads current state and
rejoins (no missed events, no replay logic), and debugging a 4-day run
is `cat mode.json`. A directive line applies exactly once (the fill bump
must not double-add while the same line sits in the file).

Data plane = the stores (nfs / s3 / rados). Thread safety: object names
come from `itertools.count` (atomic `next()`); the s3 client's boto3 pool
is sized to `max(8, concurrency)` with SDK retries fully off
(`max_attempts: 0` — botocore normalizes the RGW suite's
`max_attempts: 1` to 2 total attempts, i.e. one hidden retry, which an
engine gating on per-attempt stats must not have).

Shared state and locking: `stats_lock` guards counter updates;
`index_lock` guards the `names` index (delete victims are removed before
the op and restored on failure, so two threads never delete the same
name); the latency/error stats objects carry their own locks; the
director-rebound scalars (mode, fill_limit, ratios) need no lock under
the GIL. Never hold `stats_lock` and `index_lock` together.

Stats pipeline: every op attempt — success or failure — is timed by
`timed_op` and lands in the per-op-type ring (rolling nearest-rank
p50/p95/p99, matching the RGW suite's percentile convention) and the
lifetime log2 bucket histogram; failures additionally increment the
matching error class. The director snapshots both blocks into `stats.json`
at every flush; `read_worker_stats` / the collate helper / the A6 ladder
gates consume them. Rolling (not cumulative) percentiles are deliberate:
a multi-day soak trend gate must see degradation, not an average frozen
on early samples.

Lifecycle: config JSON → store init with bounded retries (every failure
recorded in stats — an init crash is never silent, run 249/test5's
lesson) → optional shared-read-target provisioning (idempotent) →
start jitter → op threads start → phases driven by mode file →
`stop` → director joins threads (30 s cap; daemon threads cannot wedge
process exit) → final stats flush.

Workflow with the suite (per client):

```
start_worker(node, cfg)     push script + config; nohup; mode starts "fill"
set_worker_mode(node, ...   fill / "fill +<bytes>" / "steady read=.. list=.."
                             burst=.." / "stop" — plain printf to the file)
read_worker_stats(node)     cat stats.json (10 s cadence by default)
worker_alive / stop_worker  kill -0 liveness; stop → final stats
```

Extension points: new steady-mix modes extend `parse_mode_line` (knob
keys) + `steady_unit` (one branch) + the director apply-once block;
new transports implement write/put_named/read/delete/list_names/list_op.
The A2 soak collector builds on the stats v2 blocks; the A6 ladder
phases set `perf_ladder` and consume the percentile gates.

### Detached multi-day soak (HRN-A2)

The multi-day defects (23394 mgr OOM @219 agents, 20993's 4-5-day RSS
climb) are invisible to in-process monitors by construction: TC-B4's
soak is clamped to the Jenkins wall clock and `run_burst_case` stops
its monitors in a `finally`, resetting the trend every case (audit T2).
A2 adds the missing cluster-side half — everything runs under `nohup`
on the cluster and survives job boundaries:

- `utils/soak_collector.py` — single stdlib file, nohup'd ON THE
  INSTALLER by `start_soak_collector` (same deploy discipline as the IO
  worker). Samples the active mgr's RSS/CPU every `soak_sample_interval`
  (default 30 s) via `ceph mgr dump` + `ceph orch ps` + ssh'd `ps`
  (canary-verified; `soak_ssh_cmd` overrides discovery; `local-ps` mode
  for validation), snapshots `ceph cephadm agent-stats` every 60 s, and
  appends both to JSONL in `/root/agent_scale_soak/`. Control = a stop
  file; liveness = the `status.json` heartbeat rewritten every cycle;
  the sampling loop NEVER exits on errors (a transient cephadm-shell
  hiccup is a null sample, not a death).
- `utils/soak_gate.py` — pure gate: parses the JSONL, splits segments
  on (active_mgr, hostname, pid) so a failover or restart can neither
  mask nor fake a climb, fits a least-squares KB/hour per segment
  (after a per-segment warmup exclusion), and fails the run only on
  SUSTAINED slope above `max_rss_slope_kb_per_hour` (0 = report-only,
  per audit T3's sequencing). The 20993 signature is ~160 MB/h; the
  suite default gate is 50 MB/h.
- TCs: `test_agent_scale_soak_start.py` (the soak-start suite's LAST
  case: verify workers steady, discover ssh, start the collector, write
  `soak_state.json` with the planned gate time, return — the job ends,
  collector + workers keep running) and `test_agent_scale_soak_gate.py`
  (the follow-up job: enforce the slope gate, summarize the agent-stats
  trend, stop workers + collector, emit evidence).
- Suites: `tier3-cephadm-agent-scale-soak-249.yaml` (B1→B2→B3→soak
  start, `soak_days: 4`) and `tier3-cephadm-agent-scale-soak-gate-249.yaml`
  (the day-N gate job). `clamp_soak_duration` exempts `soak_days` runs
  from the wall-clock clamp (A2.3).
- The gate job's cluster re-attachment is an open integration question
  with Jenkins (the yaml header documents the no-cephci fallback:
  `cat samples.jsonl` off the installer + run `soak_gate.evaluate_soak`
  locally, stop workers/collector by hand).
- Acceptance harness (A2.4): `unittests/ceph/test_soak_collector.py`
  proves the whole detect-a-climb machinery in seconds — a real leak
  process sampled through the real ps/pgrep path by the real collector
  trips the gate; an idle process passes. The full-scale 4-5-day
  validation against a controlled climb runs the same code paths on the
  rig.

### Per-daemon monitor packs (HRN-A3)

`utils/daemon_packs.py` generalizes monitoring beyond the active mgr
(audit T4): packs plug into `BackgroundMonitor(packs=...)` and run in
their own PackMonitor thread (one thread pool for all targets; a
failing sample or a dead ceph CLI becomes an error sample, never a dead
monitor). Suites opt in with `scale.monitor_packs` — absent key keeps
the monitor exactly as before; the built-in mgr path is untouched
because the TC-B* gates consume it. Pack summaries land in every case
report under `pack_summaries`.

- `mds` — per-rank RSS (orch-ps discovery + ps on the rank's host), rank
  states via `ceph fs status` (up:resolve and friends flagged per cycle;
  state transitions timed — the replay-timer evidence for the F-family),
  MDS slow-op census from health detail, per-rank cache and stray /
  old_inode counters from `ceph tell <name> perf dump` (defensive: absent
  counters on a build are simply absent, never an error).
- `rgw` — per-daemon RSS, GC backlog (`radosgw-admin gc list --max-items`,
  10-min cadence), crash watcher (`ceph crash ls` diffed per cycle; new
  crash IDs become `crash` events).
- `nfs` — ganesha RSS + thread + FD counts (`ps` + `/proc/<pid>/task|fd`),
  grace-activity deltas from the ganesha logs (best effort; the grace
  *state* table is A5's prometheus job).
- `mirror` — cephfs-mirror / rbd-mirror RSS plus the series-identity
  watchdog: a pid change or vanished daemon is a `series_reset` event —
  the harness-side half of FM8's reset detection. No-ops when the
  services aren't deployed (the burst shapes run none).
- `hygiene` — /var/log used-KB trend, journald drop/suppress counts,
  and the metrics-correctness spot check (active-mgr :9283 prometheus:
  negative-sample count + `available_file_count`-class watch hits).
  Defaults to the installer host; add hosts via `hygiene_hosts`.

All parsers are pure module-level functions; the pack tests
(`unittests/ceph/test_daemon_packs.py`) run them against fake
installer/cluster nodes, including the crash-watcher once-only
semantics, the MDS up:resolve flag, and the mirror pid-change watchdog.

### Harness self-timing + orch-wedge detection (HRN-A4)

Audit T5's two blind spots are closed: the 83696–83704 "poll succeeded,
took four minutes" shape and 21431's SSH→agent-switch orch wedge used
to run undetected until timeouts.

- **PollTimer** (scale_helpers): every monitor poll — health detail,
  mgr dump, orch ps, the mgr-host ps, orch status, agent-stats — is
  timed and lands in per-command p50/p99/max summaries. A poll slower
  than `poll_stall_warn_sec` (default 120 s, 0 disables) logs a POLL
  STALL and records it as a stall event. Stalls are alerts/evidence by
  default; turning them into a case gate is a per-profile A6 decision.
- **OrchWedgeProbe** (scale_burst_ops, rides the orch-status poller at
  `orch_wedge_poll_sec`/300 s): reads the active mgr's
  `dump_ops_in_flight` on its host (via `cephadm enter`) and alerts when
  the oldest op stuck `queued for module` exceeds
  `orch_wedge_queue_age_sec` (default 900 s) — the state string comes
  from MgrOpRequest itself, so this is the literal 21431 signature.
  Best effort: when the surface is unavailable on a deployment the probe
  records an absent sample and the poll-duration stall alert remains
  the primary signal.
- Every case report gains `poll_latencies` (monitor/orch/agent_stats
  p50/p99/max + stall events) and `orch_wedge` (probe summary +
  events). `parse_ops_in_flight` handles both the JSON-formatter and
  text-table TrackedOp dump forms (pure, unit-tested).

### Prometheus as a data source (HRN-A5)

`utils/prom_source.py` — the bounded read path for observability §12:
RECENT-WINDOW instant queries only (rate()[2m] style; no range pulls —
prometheus itself is slow with many PGs, upstream 82914), per-query
curl timeouts, a small fixed query set (`DEFAULT_LADDER_QUERIES`:
pool IOPS/MBps, OSD apply/commit top-5, rgw req rate, scrape duration).
`snapshots_prom` resolves the prometheus host via orch ps (fallback:
the installer — the 249 conf co-locates them) and runs the queries per
ladder step; every query failure is an error entry, never an exception.
`divergence_check` (A5.2) flags ladder steps where client p99 climbed
>20% while the cluster-side rate stayed within 5% of baseline — the
"drop in the path" signature behind the two-run compare.

### Workload ladder + baseline discipline (HRN-A6)

`test_agent_scale_ladder.py` — five FIXED profiles as suite phases
(small_file 4 KiB mix, large_file 64 MiB streams, metadata churn,
mixed_steady 70/30, admin_listing), `ladder_iterations` (3) each at
`ladder_step_sec` (60 s). Worker support: `size=<bytes>` mode knob
(write-size override) and the bare `reset` token (clears the rolling
latency rings so each step's p99 describes the step alone; lifetime
counters kept). Per step: client deltas from stats v2 + cluster-side
prometheus snapshot. The FIRST run writes `ladder_baseline.json`
(`ladder_baseline` knob, default CWD — set it on the timing share for
cross-run gating); later runs gate ops/s + p99 within
`ladder_threshold_pct` (5%). The T9 transport pin is enforced.
Metadata (A6.3): every case result carries `metadata` (build versions,
fsid, suite scale, engine identity) via `case_metadata`.

`utils/perf_model.py` — the parameterized `time = a + b*N` gates
(A6.2): first runs RECORD (least-squares fit over ≥2 points, constants
in a JSON model file), later runs GATE drift (tolerance_pct; the gate
uses the PREVIOUS fit so one wild point cannot redefine the model).
Model keys are the audit formulas (m1_replay_rate, f2_anchor_opens,
rm3_dead_time, v4_knee); B-series runs feed the constants.

### Upstream 83705/83704 dataset (HRN-A7)

`utils/upstream_dataset.py` — assembles the publishable dataset every
case (best effort, never a gate): CLI p99 per command + stall counts
(A4), agent report cadence (agent-stats pacing refresh_rate), post-
failover `pg_ready` windows (`ceph pg stat -f json` → pg_info.pg_ready,
the mgr's PG-map repopulation signal — `pg_ready_window` polls it
bounded), and prometheus collect durations. Written next to the case
artifacts as `<case>_83705_dataset.json`, path recorded in the results;
attach to the tracker #83705/#83704 threads.

Topology numbers come from the cluster conf (roles + `location` zone
labels); `scale.*` in the suite yaml only carries counts/knobs for
verification and timeouts, so the 249 and 591 suites differ only in those
numbers (plus the 591 RGW-only shape noted above). Timing artifacts use the
same collate helper as the regression
suite (`agent_scale_timings*.json` / `.html`), including per-orch-op
durations and mgr RSS summaries.

## Upgrade-then-expand path suite (591 nodes)

`suites/<release>/scale/agent/tier3-cephadm-agent-scale-upgrade-591.yaml`
uses the SAME conf as the single-burst 591 suite
(`conf/<release>/scale/agent/591-node-agent-scale.yaml`) but deploys in
stages on the 9.2 baseline and upgrades to umbrella under IO:

- Initial footprint: 1 mon-mgr + 30 osd hosts (720 OSDs) + 5 rgw per zone =
  108 ceph hosts, agent OFF (`use_agent: false` in TC-U1/TC-U2; the burst
  deploy module skips the agent waits, and `cluster_nodes()` excludes the
  bare client/haproxy VMs from the host-add spec).
- TC-U3 fills to 10% raw through the haproxy endpoints; TC-U4 enables the
  agent best-effort on 9.2 (`agent_required: false` — a build without
  `mgr/cephadm/use_agent` logs the miss and passes; TC-U4b re-runs
  post-upgrade with `agent_required: true` and gates on N/N agents). TC-U4
  also writes the current cert_store state to the installer as the
  pre-upgrade snapshot (`utils/scale_cert_store.py`) that TC-U4d's A15
  migration gate compares against.
- TC-U4b additionally gates the somaxconn listener pre-flight
  (`net.core.somaxconn` on the active mgr host >= `min_somaxconn`, default
  512 — cheroot's backlog is kernel-capped, PR366 §6.3) and the B8
  orch-ps agent-version gate (every running agent reports a real version,
  not `<unknown>` — the open Run-5 regression). Both are warn-only on the
  TC-U4 baseline path.
- TC-U4c wires the previously orphaned `test_agent_upgrade.py`: every
  agent daemon running post-upgrade and no CEPHADM_AGENT_DOWN survives.
- TC-U4d `test_agent_scale_burst_cert_store.py` — PR366 A14/A15 gates:
  every running-agent host has its own `cert_store.target.*` cert+key
  entry and no agent per-name entry still carries targets (A14); when the
  pre-upgrade snapshot carried legacy per-name targets, they must have
  been moved to per-target entries on the first umbrella mgr load (A15 —
  "TLSObjectStore: Moved N target(s)" mgr-log line as best-effort
  evidence; without pre-upgrade agent state the migration is N/A and only
  the layout is gated). `cert_store ls` CLI probe and per-name entry
  sizes are reported. The "remove host -> entry gone" cleanup criterion
  stays with the scale-N host-removal cycle (to-do 15).
- TC-U5 is the shared `test_cephadm_upgrade.py` module (repo/ceph-common
  update with `upgrade_client`, registry login, `ceph orch upgrade`
  monitored to completion) run while the client IO continues in the
  background. The upgrade target comes from TC-U5 `args.rhcs-version`
  resolved with `release: released` — customers upgrade GA → GA and never
  see private composes; run the job with `--rhbuild <latest-9.2>` for the
  deploy version.
- TC-U6 bumps the RUNNING workers' fill limits in place via the mode-file
  directive `fill +<bytes>` (no restart — the object index and steady
  stats survive) to reach 15% raw, then flips to `steady delete=0.3`
  (70% read / 30% write with a per-iteration 30% delete stream; the
  delete mix is gated in TC-E4 via `steady_delete_ratio`).
- TC-E1/TC-E3 (`test_agent_scale_burst_expand.py`) add the remaining osd
  (420) / rgw (15) hosts with ONE orch apply each while the IO runs; the
  label-based service specs reconcile the new daemons onto them, and
  TC-E3 re-runs `deploy_haproxy` so the balancers front all 30 daemons.
  TC-E2 is the burst mgr-failover case at 528 hosts; TC-E2b re-runs the
  TC-B6 restart-storm module on the 528-agent fleet under IO.
- Every phase TC merges the shared `agent-upgrade-scale-591` base scale
  (YAML merge key at the top level; the suite loader reads only `tests:`)
  and overrides the counts in play, so `expected_hosts` grows
  108 → 528 → 543 across the suite.

## Tier2 functional suite — PR366 backport coverage

`suites/<release>/cephadm/tier2-cephadm-agent.yaml` (umbrella + tentacle)
runs on the 4-node lab (conf
`conf/<release>/cephadm/1admin-4node-1client-cluster.yaml`: node1-3 ceph
hosts, node4 client). Besides the long-standing TC-DEP/CFG/FUNC/HA/SEC/KI
cases (mapping table in the suite header), the tail of the suite carries
the PR366 (ceph/ceph#366, upstream #73580) backport sign-off scenarios
from the workspace doc `pr366_review_test_scenarios.md` §2.1:

| Module | Subtests | PR366 scenario |
|---|---|---|
| `test_agent_spec.py` | spec_defaults_when_unset, spec_normalization, spec_validation_ssl_false, spec_validation_cert_source, spec_remove_refused, spec_apply_refused, spec_undelete_cancellation | A3 spec ownership / SpecStore.undelete; A5 listener-cred enforcement |
| `test_agent_pacing.py` | pacing_show_config, persistence_skip, compression_toggle | A6 pacing formulas + agent.json adoption; A7 persistence-skip counters; A10 compression + 415/400 negatives |
| `test_agent_deployment.py` | listener_exit_contract | A9 delta: exit-on-listener-failure + systemd start-limit (30min/5) |
| `test_agent_hostadd.py` | mtu_check_default, failed_add_hygiene | A12 MTU default off; A13 failed-add hygiene (#71978) |
| `test_agent_hostadd.py` | host_add_remove_cycle | A6 config-push fan-out gate + A14-lite per-host key cleanup |

Pure logic lives in `cephadm_agent/utils/functional_ops.py` — the mgr-side
`AgentEndpoint` auto-pacing formulas mirrored 1:1, a recursive agent-stats
persistence-skip walker, a tolerant `show-config` parser and the agent
spec YAML builder — with unit tests in
`unittests/ceph/test_agent_functional_ops.py` (bracketing points of the
scenario doc: N=16/21/100/200/305/1000, the N≈849 report-timeout cap, the
concurrency cap at 20).

Notes for whoever picks this up:

- **Ordering:** `host_add_remove_cycle` runs LAST — it adds the client
  node as a ceph host (an agent deploys there) and removes it again to
  restore the shape. Its `finally` always removes the host and resets
  `mgr/cephadm/check_mtu_on_host_add`.
- **Build expectations:** `pacing_show_config` and the spec-validation
  subtests hard-fail on builds without PR366 (`ceph orch agent
  show-config`, agent.json pacing keys) — tier2 targets current umbrella
  builds. The agent-stats consumers (persistence_skip, the compression
  stats gate, the fan-out gate) tolerate a missing CLI and degrade to
  report-only, matching the scale-suite policy.
- **failed_add_hygiene** uses TEST-NET-1 addresses (192.0.2.x) so the
  check-host failure is deterministic; each failed add takes ~60s+ to
  time out (bounded by the per-check timeout, no overall batch timeout).
- **Verified still unfixed:** IBMCEPH-16022 — the mgr /data handler
  returns HTTP 200 with `Bad metadata: Got wrong keyring...` on a wrong
  keyring, and the agent only logs the reply; `defect_auth_response`
  stays disabled (evidence and code pointers in the suite header).
- **`test_agent_upgrade.py`** (post-upgrade agent health) is referenced
  by no suite on this branch: the upgrade-then-expand suite
  (`tier3-cephadm-agent-scale-upgrade-591.yaml`) lives on the
  `scale/cephadm-agent` branch. Wire it there as TC-U4c, after TC-U4b.

## Guest image

Per-node `image-name` is omitted. The VM image comes from `--inventory`:

- `conf/inventory/ibm-rhel-9.8.yaml` (`rhel-98-server-amd64-kvm`)
- `conf/inventory/ibm-rhel-10.2.yaml` (`rhel-102-server-amd64-kvm`)

RHEL 9.6 is an older image than the builds this suite is compared against
(9.8 and 10.2), so timings from a 9.6 guest would not line up with those runs.

## Timings

`tests/cephadm/cephadm_agent/utils/collate_scale_timings.py` is the helper
(JSON + HTML, and a two-run compare). Shared scale ops live in
`cephadm_agent/utils/` (`scale_helpers.py`, `scale_regression_ops.py`).
Each TC calls the collate helper from `scale_regression_ops.print_report`.

```bash
PYTHONPATH=tests/cephadm python3 -m cephadm_agent.utils.collate_scale_timings \
  /path/to/runA /path/to/runB -o /tmp/compare.html --md /tmp/compare.md
```

Artifacts land in the CephCI log dir (`agent_scale_timings*.json` / `.html`),
which the job already collects.

Optional copy onto storage from the cluster under test: mount that share
first (CephFS `agent-scale` or an NFS export), then set
`scale.timing_share` or `CEPHCI_SCALE_TIMING_SHARE` to the mount path.
`publish_timings_to_share()` copies the timing files there at the end of
each case. The helper does not mount the share itself, so a failed mount
cannot fail the agent measurement.
