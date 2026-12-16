# NFS-Ganesha READ-Delegation Grant Absence — RCA Book

*IBMCEPH draft (HELD, product · 65 below gate) — NFS CI healer, 2026-12-16*
*Audience: everyone — QE, dev, support. No prior NFSv4 knowledge required beyond "a server can lend a file lock to a client".*

---

## 1. The one-paragraph version

Three NFSv4.2 suite rows on **tentacle-nfs-ganesha-regression-ci #165** (Ceph 9.2, compose `20.2.2-386.el9cp`, rhel-9 clients) fail because the test waits 20s for the server to **grant a READ delegation** and the grant never comes: the client's OPEN request asks for one (`Share Access = 1048577` = `WANT_READ_DELEG | READ`), the server answers `NFS4_OK` but with **`delegation_type 0`** — "no delegation" — and its log never enters the grant path (`no "Attempting to grant delegation"`, no `"Delegation type not supported"`). WRITE delegations are granted normally **in the same run, by the same server, through the same capture pipeline**. An earlier run on an *older server image* granted READ fine. Everything below is the evidence for why we believe this is a **server-side regression in the ganesha image between `v9.9.2-30777` (compose -384) and `v9.9.2-31109` (compose -386)**, not a test bug.

## 2. What a delegation is (30 seconds)

NFSv4 lets the server *lend* a file to a client: "you hold the WRITE delegation; nobody else writes it, so cache aggressively; I'll ask for it back (RECALL) if someone else wants it." READ delegations do the same for reads. The client *asks* by setting **WANT bits** in the OPEN (`share_access`): `OPEN4_SHARE_ACCESS_WANT_READ_DELEG` = bit 0x100000. The server is *allowed* to say no silently — RFC 8881 §16.1 makes granting discretionary — so `delegation_type 0` is a *legal* reply. The bug is that it's a *behavior change*: the same ask used to be granted.

## 3. The failure, exactly as the server printed it

```
14/12/2026 08:16:39 : ganesha.nfsd-2[svc_24] nfs4_op_open :STATE :DEBUG :Entering NFS v4 OPEN handler
14/12/2026 08:16:39 : ganesha.nfsd-2[svc_24] nfs4_op_open :STATE :F_DBG :OPEN: Claim type = 4, Open Type = 0,
                        Share Deny = 0, Share Access = 1048577          <-- WANT_READ_DELEG | READ (0x100001)
14/12/2026 08:16:39 : ganesha.nfsd-2[svc_24] nfs4_op_open :STATE :F_DBG :END OF nfs4_op_open:
                        res: status NFS4_OK, stateid= 1, rflags 4, delegation_type 0   <-- no delegation
(no "Attempting to grant delegation" line; no "Delegation type not supported" line)

2026-12-14 08:17:05,240 nfs_verify_delegation_revoke_recall:425 ERROR -
  read_read_no_recall_grant: timed out after 20s waiting for delegation log events (patterns=[])
```

Same signature three times: `read_read_no_recall_grant` (08:17), `read_setattr_recall_grant` (08:21), `read_write_io_recall_grant` (08:27). `patterns=[]` is benign — that particular wait is predicate-driven (it greps for the grant event), not pattern-driven.

## 4. Why this is NOT the test, the pipeline, or the cluster

1. **The client asked correctly.** `Share Access = 1048577/1048578/1048579` — the WANT_READ_DELEG bit is set in every failing window (plain READ would be `1`).
2. **The capture machinery works.** In the *same run*, the WRITE-grant rows pass (`0:05:03`, `0:05:11`) and the predicate matches WRITE grants through the identical `tailf` + regex path. A capture/predicate failure would break both.
3. **The config is right.** The cluster-level module (`Verify cluster and export level NFSv4 delegations`, Pass `0:03:58`) sets `Delegations = true;` on the ganesha template via config-key, redeploys, and verifies it inside the container; the failing exports are created `--delegations rw` and `ceph nfs export get` confirms `delegations: rw` (`_expect_export_delegation` would have raised on mismatch — it didn't).
4. **Not the unmasking fix.** PR #6465 (the PID refresh) touched only how the test *finds the container*; this run has zero `Failed to get Ganesha PID` hits.
5. **Not a crash.** 0 coredumps; all scan windows clean.

## 5. The evidence that points at the server image

| Run | Date | Server image (NFS container) | Compose | Platform | READ grant behavior |
|---|---|---|---|---|---|
| #159 | 11-20 | (pre-30777 family) | 20.2.2-368 | rhel-10 | **granted** (type 4), 0 timeouts |
| #162 | 12-11 | `ceph-9-rhel10:v9.9.2-30777` | 20.2.2-384 | rhel-10 | **granted** (type 4 @ 09:45:09) — its only delegation failure was a *spurious recall* (draft J), i.e. grants worked, recall behavior differed |
| #164 | 12-11 | `ceph-9-rhel10:v9.9.2-31109` | 20.2.2-386 | rhel-9 | masked — family never reached the grant wait (9 PID-fetch failures) |
| **#165** | 12-14 | `ceph-9-rhel10:v9.9.2-31109` | 20.2.2-386 | rhel-9 | **REFUSED** — `delegation_type 0`, no grant attempt, 3 rows fail |

Both runs pull the **same image stream** (`preprod.icr.io/cp/ibm-ceph/ceph-9-rhel10`), different tags: `v9.9.2-30777` (granting) → `v9.9.2-31109` (refusing). The server binary changed between the two runs; the test code did not (test identical, verified by commit: t162 main @ `e33a1b2a06a9`'s ancestor, t165 fix branch = same delegation modules).

## 6. The theory (ranked)

**T1 — server-side gating regression in the image (most likely).** Between `30777` and `31109`, ganesha's `nfs4_op_open → do_delegation` path gained (or hit) a gate that declines READ grants while still granting WRITE. In ganesha, WRITE delegation grants are gated by `FSAL_CEPH` support and the client's callback path; READ delegation additionally requires the server to trust the client's *state* more (READ delegations are recall-wide). A plausible concrete gate: the image's ganesha was rebuilt against a `nfs-ganesha-ceph` that changed `delegation_enabled` handling for read vs write, or a config default (`NFS_CORE_PARAM` / `Protocols`) shifted between tags. **Falsifier:** run the same suite against the `30777` tag on rhel-9 → if READ grants return, T1 confirmed; if not, look at T2.

**T2 — platform-dependent callback path (possible, untested).** rhel-9 clients negotiate NFSv4.2 sessions/back-channel differently from rhel-10. The server may decline READ delegations when it cannot reach the client's callback channel (WRITE grants survive because the server can always recall by revoking state). t164 (rhel-9, `31109`) never reached this code, so we have **no rhel-9 granting control at all** — platform and image are confounded. **Falsifier:** the same `31109` image on a rhel-10 client run, or a `-384` compose on rhel-9. One of these two runs splits T1 from T2 decisively.

**T3 — compose-level config drift (less likely).** The `-386` compose could ship a cephadm ganesha template whose defaults disable READ delegation unless explicitly set. But `set_cluster_delegation` writes `Delegations = true;` and the in-container verification passed, and export-level `--delegations rw` was confirmed by `export get` JSON. If a *hidden* default (e.g. `delegation_sequence`, an NFSv4.0-only knob that forces the server to decline when the client doesn't promise sessions) drifted, it would produce exactly this signature. **Falsifier:** diff the rendered `ganesha.conf` between a `-384` and `-386` cluster (both were captured by the suite's backup step — recoverable from the log hosts when VPN allows).

## 7. What would confirm each theory (the cheap experiment order)

1. **Rerun `tier1-nfs-ganesha-v4-2` pinned to image tag `v9.9.2-30777`** on the same rhel-9 shape → READ grants return? T1 confirmed, file on the ganesha image.
2. If not: rerun `-386` with **rhel-10 clients** → grants return? T2 (platform/callback).
3. Pull the two rendered `ganesha.conf`s (t162's and t165's node tars) and diff `NFS_CORE_PARAM` + export blocks → T3.
4. 10.0 umbrella control: u22's v4-2 branch is a zero-row aggregation artifact (TSM driver only), so no suite-level 10.0 control exists today — worth adding one when this bug is filed.

Each step is one Jenkins trigger — **approval required** (the healer never triggers without the approval table).

## 8. The bug draft (what gets posted to Jira once approved / gate cleared)

> **Summary:** [9.2] NFS-Ganesha silently refuses READ (type-4) NFSv4 delegations on image v9.9.2-31109 (compose 20.2.2-386.el9cp) — WANT_READ_DELEG OPEN answered NFS4_OK/delegation_type 0, no grant attempt, WRITE grants flow in the same run.
> **Severity:** Major (functional gap; RFC-permissive but a behavior regression vs v9.9.2-30777; no data loss, no crash). **Priority:** P3 proposed. **Component:** nfs-ganesha.
> **Affects:** 9.2, 20.2.2-386.el9cp, rhel-9 clients. **Not reproduced** on -384/rhel-10 (grants observed) — image-vs-platform confounded, see theory section.
> **Reproduction:** tentacle-nfs-ganesha-regression-ci, BUILD_VERSION=9.2, RHEL_VERSION=rhel-9, BUILD_TYPE=IBM, CLOUD_TYPE=ibmc → suite `tier1-nfs-ganesha-v4-2.yaml` → rows revoke_recall / conflict / file_operations — each fails in ~4-5 min at `wait_for_delegation_grant(hold_mode="read")`.
> **Evidence:** §3 verbatim capture; §5 occurrence matrix; §4 controls (same-run WRITE grants pass; cluster Delegations=true verified in-container; export `delegations: rw` verified via export get).
> **Dev investigation:** `nfs4_op_open → do_delegation` READ gating in ganesha v9.9.2-31109 vs -30777; NFS_CORE_PARAM defaults diff; callback-path check on rhel-9 clients.
> **What it is NOT:** the test (client asks, machinery proven), the PID fix (#6465), "type not supported" (line absent), closed IBMCEPH-13777 (that blocked ALL grants incl. WRITE; here WRITE flows), a crash (0 coredumps).
> **doc_refs:** RFC 8881 §16, RFC 7862 §3, IBMCEPH-13777 (closed), PR red-hat-storage/cephci#6465.

## 9. File pointers (evidence pack)

- Console (805 KB): `logs/tentacle-nfs-ganesha-regression_165/console.txt` — failing windows L8216-L8256
- Per-test logs (VPN-recovered mirror, verbatim-matched): `logs/tentacle-nfs-ganesha-regression_165/raw/vpn_fill_20261216/*.log`
- Draft (full Jira text): `logs/tentacle-nfs-ganesha-regression_165/box_share/09_jira_draft_read_deleg_grant_absence.txt`
- Controls: `logs/tentacle-nfs-ganesha-regression_162/09_jira_draft_delegation_read_read_recall.txt` (granting-run context)
- Jenkins: https://149.81.216.83/job/tentacle-nfs-ganesha-regression-ci/165/consoleText

*Status: HELD below gate (65) — single firing, image-vs-platform confounded, no rhel-9 granting control. Filing trigger: 2nd repro, a §7 falsifier run, or Harish's explicit "file".*
