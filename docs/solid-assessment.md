# SOLID assessment of the cephci v1 class models

Companion to [classes.md](classes.md). This is an honest review of how the
v1 class models hold up against the SOLID principles, with actionable
findings marked as ToDo items.

> **Note:** v1 is the legacy generation; v2 is the go-forward framework.
> The ToDo items below are worth fixing in v1 only where v1 will keep
> running for a while (bug fixes, cheap safety nets). The structural
> findings are primarily **lessons to carry into v2** — see
> [v2-sut-plan.md](v2-sut-plan.md).

Legend: ✅ adheres · ⚠️ partial · ❌ violated

---

## S — Single Responsibility ⚠️

### Findings

| # | Finding | Severity |
|---|---|---|
| S-1 | `CephNode` ([ceph/ceph.py:1454](../ceph/ceph.py#L1454)) is a god class: SSH connection lifecycle, command execution, file transfer, firewall administration, OS repo/package setup, LVM provisioning, and role-object management — ~6 responsibilities in one ~1300-line class. | high |
| S-2 | `Ceph` ([ceph/ceph.py:41](../ceph/ceph.py#L41)) mixes cluster containment, ansible inventory generation, package/repo orchestration, and health verification. | medium |
| S-3 | Clean counter-examples worth preserving as patterns: `SSHConnectionManager`, `RolesContainer`, `NodeVolume`, `WaitUntil`, `parallel` — each does exactly one thing. | ✅ |

### ToDo

- [ ] **S-1** Extract the repo/package setup and LVM provisioning method groups out of `CephNode` (they are deployment concerns, not node-identity concerns).
- [ ] **S-2** Split `Ceph`'s deployment-orchestration methods (inventory, packages) from its cluster-model/containment role.
- [x] **S-3** No action — keep these classes as the style reference.

---

## O — Open/Closed ⚠️

### Findings

| # | Finding | Severity |
|---|---|---|
| O-1 | `CephObjectFactory.create_ceph_object` ([ceph/ceph.py:3237](../ceph/ceph.py#L3237)) dispatches on hard-coded role strings with `if role == ...`. Adding a new role requires editing the factory. | medium |
| O-2 | **Latent bug enabled by O-1:** `if role == self.CLIENT_ROLES` ([ceph/ceph.py:3248](../ceph/ceph.py#L3248)) compares a string to the *list* `["client"]` — always `False`. `CephClient` is never instantiated by the factory; `client` roles silently get a plain `CephObject`. | bug |
| O-3 | The `ceph_admin` layer is the good example: a new service is a new module subclassing `Orch` plus mixins — no existing file edited. | ✅ |

### ToDo

- [ ] **O-2** Fix the comparison: `if role in self.CLIENT_ROLES:` — one-line bug fix, safe to land in v1.
- [ ] **O-1** Replace the if/elif chain with a role → class registry (dict) that the factory reads; extension becomes registration, not editing.

---

## L — Liskov Substitution ❌

### Findings

| # | Finding | Severity |
|---|---|---|
| L-1 | `CephDemon.container_name` is a read-**write** property (setter at [ceph/ceph.py:2863](../ceph/ceph.py#L2863)), but `CephOsd` overrides it as read-only ([ceph/ceph.py:2922](../ceph/ceph.py#L2922)), dropping the setter. Code that assigns `demon.container_name = x` works on any `CephDemon` but raises `AttributeError` on a `CephOsd`. | medium |
| L-2 | `CephOsd.is_active`'s setter ([ceph/ceph.py:2936](../ceph/ceph.py#L2936)) is a silent no-op — a discarded write instead of an error. Quieter cousin of L-1. | low |
| L-3 | The five `CephVMNode*` provider classes have no formal contract — substitutability is enforced only by discipline; drift surfaces at runtime on real infrastructure. | high |

### ToDo

- [ ] **L-1** Restore the setter on `CephOsd.container_name` (or make the parent property read-only) so the hierarchy is substitutable.
- [ ] **L-2** Make `CephOsd.is_active`'s setter either meaningful or explicitly raising.
- [ ] **L-3** Define an explicit `CephVMNode` abstract base class or `typing.Protocol` so the provider contract is checked, not remembered.

---

## I — Interface Segregation ⚠️

### Findings

| # | Finding | Severity |
|---|---|---|
| I-1 | `CephNode` publishes its entire ~60-method surface to every consumer; tests couple to whatever they reach. | high |
| I-2 | `Orch` inherits ~13 mixins, so every service wrapper (e.g. `RGW`) exposes `upgrade`, `pause`, `reconfig`, `redeploy`, ... whether or not those verbs are meaningful for that service. | medium |

### ToDo

- [ ] **I-1** No v1 action (a real fix means re-cutting the interface). Carry into v2: keep entity interfaces minimal; expose verb groups as separate capabilities.
- [ ] **I-2** No v1 action. Carry into v2: compose per-service capability sets instead of one fat command interface.

---

## D — Dependency Inversion ⚠️

### Findings

| # | Finding | Severity |
|---|---|---|
| D-1 | `CephNode` constructs its own `SSHConnectionManager`s ([ceph/ceph.py:1555](../ceph/ceph.py#L1555)) — the high-level node model is welded to a concrete paramiko-based implementation. | medium |
| D-2 | Provider SDK clients live inside the `CephVMNode*` classes; the domain model cannot be exercised without real cloud credentials. | medium |
| D-3 | `CephAdmin.__init__(cluster, **config)` depends on the `Ceph` abstraction rather than reaching into nodes — right direction. `CephObject` → `node` delegation likewise. | ✅ |

### ToDo

- [ ] **D-1/D-2** No v1 action. Carry into v2: inject connection/exec abstractions; keep SDK clients behind driver boundaries so the orchestrator is testable without real infrastructure.

---

## Summary

| Principle | Verdict | Biggest offender |
|---|---|---|
| Single Responsibility | ⚠️ | `CephNode`, `Ceph` |
| Open/Closed | ⚠️ | `CephObjectFactory` (+ O-2 bug) |
| Liskov Substitution | ❌ | `CephOsd.container_name`; untyped provider seam |
| Interface Segregation | ⚠️ | `CephNode` surface; `Orch` mixin fatness |
| Dependency Inversion | ⚠️ | Concrete SSH/SDK dependencies |

**Cheap fixes worth landing in v1 now:** O-2 (one-line bug), L-1.
**Everything else:** design constraints for v2, captured in
[v2-sut-plan.md](v2-sut-plan.md).
