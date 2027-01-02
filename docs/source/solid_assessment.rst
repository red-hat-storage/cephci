SOLID Assessment
****************

``development_guidelines.rst`` asks every contributor to apply the SOLID
principles during test automation development. This document assesses how
well the CephCI framework itself lives up to that ask. It is a snapshot of
the codebase at the time of writing; every finding cites concrete code so
it can be re-checked and re-scored later.

Scope: the framework core — ``run.py``, ``ceph/``, ``cephci/``,
``compute/`` and ``utility/`` — as seen by a test author.

Summary
-------

.. list-table::
   :header-rows: 1
   :widths: 12 22 66

   * - Principle
     - Verdict
     - Key evidence
   * - SRP
     - Weak in the core, strong in the cephadm layer
     - ``run.py`` and ``CephNode`` each carry many unrelated
       responsibilities; the ``ceph_admin`` wrappers are role-focused.
   * - OCP
     - Mixed
     - Mixin composition and suite overrides enable extension, but adding
       a cloud means editing ``run.py`` dispatch chains.
   * - LSP
     - Mostly good
     - The ``CephObject`` hierarchy is substitutable, but
       ``RolesContainer`` overloads ``==`` with membership semantics and
       ``WinNode`` is a documented exemption.
   * - ISP
     - Mixed
     - ``CephNode`` is a fat interface; the cephadm operation classes are
       properly segregated by service.
   * - DIP
     - Weak
     - Tests bind to concrete classes and stringly-typed method names;
       there is no abstraction over the SSH transport.

S — Single Responsibility Principle
===================================

**Where it holds**

* The ``ceph/ceph_admin/`` operation wrappers each own one service:
  ``Host`` for host operations, ``OSD`` for OSD operations, ``MON``,
  ``RGW`` and so on. A change to RGW orchestration does not touch host
  code.
* Small single-purpose utilities such as ``utility/retry.py`` and
  ``utility/log.py`` are easy to reason about and reuse.
* ``init_suite.py`` does exactly one job — suite resolution and override
  merging — and is called from ``run.py`` rather than inlined.

**Where it breaks**

* ``run.py`` (roughly 1,700 lines) parses the CLI, dispatches cloud
  cleanup and provisioning, massages per-test configuration, executes
  tests, collects logs and emails results. Seven concerns in one module.
* ``CephNode`` (in the ~3,300-line ``ceph/ceph.py``) manages SSH
  transports, command execution, file transfer, LVM provisioning for
  OSDs, firewall configuration and repository setup. A node that is a
  pure client still carries LVM and firewall code.
* ``utility/utils.py`` (~3,500 lines) is a grab-bag: run-directory
  creation, email, image validation, IPv6 resolution and container-image
  composition all live behind one import.

**Recommendation**: extract the phases of ``run.py`` into
provisioning/orchestration/reporting modules, and split ``CephNode`` so
that connection management, storage setup and OS configuration become
collaborators instead of one class. New code should follow the
``ceph_admin`` pattern rather than growing ``utils.py``.

O — Open/Closed Principle
=========================

**Where it holds**

* ``CephAdmin`` composes ``BootstrapMixin``, ``ShellMixin`` and
  ``RegistryLoginMixin``; ``Host`` composes ``MaintenanceMixin`` and
  ``Orch``. New behaviour is added by writing a new mixin, not by editing
  existing ones.
* Suite overrides (``overrides.yaml``) change cluster shape or test
  configuration without editing the suite files themselves.
* Jinja service specs (``ceph_admin/jinja_templates/``) let tests vary
  orchestration payloads declaratively.

**Where it breaks**

* Cloud selection is an if/elif chain in ``run.py``'s ``create_nodes()``
  and cleanup paths — ``openstack``, ``ibmc``, ``aws``, ``onecloud``,
  ``ocpvirt``, ``baremetal``. Adding a seventh cloud means modifying
  ``run.py`` in at least two places instead of adding a ``compute/``
  module.
* ``CephObjectFactory.create_ceph_object()`` maps roles to classes with
  an if-chain over hardcoded role names; a new daemon role requires
  editing the factory.

**Recommendation**: replace both chains with registries — a
``cloud_type`` → provider mapping built from ``compute/`` modules, and a
role → class mapping beside ``CephObject``. The provider modules already
implement a common shape (create/cleanup), so the seam exists.

L — Liskov Substitution Principle
=================================

**Where it holds**

* The ``CephObject`` hierarchy is substitutable: every subclass proxies
  ``exec_command`` to its node, so code holding a ``CephObject`` works
  with a ``CephDemon``, ``CephOsd``, ``CephClient`` or ``CephInstaller``.
* ``CephCLI`` extends ``CephAdmin`` without narrowing its contract.

**Where it breaks**

* ``CephOsd.__init__(node, device)`` diverges from
  ``CephObject.__init__(role, node)`` — the subclass cannot be
  constructed where the base is expected. The factory hides this, but
  any code constructing OSDs directly must know the special case.
* ``RolesContainer`` overloads ``==`` with *membership* semantics:
  ``node.role == "osd"`` is true even when the node's roles are
  ``["mon", "osd"]``, and comparison against a list means "all my roles
  are in that list" (subset), not equality. True equality lives in the
  separate ``.equals()`` method. The behaviour is symmetric (verified:
  ``"osd" == container`` also works) but it violates the principle of
  least astonishment — readers expect ``==`` to mean equality.
* ``WinNode`` is deliberately *not* substitutable with ``CephNode``:
  password authentication and ``win_exec`` (PowerShell) instead of
  key-based SSH and ``exec_command``. The class documents this as an
  intentional exemption for Windows iSCSI initiators.

**Recommendation**: align ``CephOsd``'s constructor with its siblings,
and prefer explicit ``in`` checks (``"osd" in node.role``) over the
overloaded ``==`` in new code — the container already supports
iteration, which makes the intent clearer.

I — Interface Segregation Principle
===================================

**Where it holds**

* The cephadm layer is the model: ``Host``, ``OSD``, ``MON`` and friends
  expose only their service's operations, built from small mixins. A
  test that needs host operations is not forced to see RGW code.
* ``fetch_method()`` (``ceph/ceph_admin/common.py``) lets a suite entry
  name exactly one operation to invoke, keeping the surface a test
  touches minimal.

**Where it breaks**

* ``CephNode`` is a fat interface. Every node — client, installer,
  mon — exposes LVM creation, firewall configuration, repository setup
  and file transfer whether or not those apply to its role. Tests
  consume the whole monolith.
* ``Ceph`` similarly mixes cluster topology accessors
  (``get_nodes``, ``get_ceph_object``) with build/repository concerns
  (``setup_rhceph_repos`` on nodes, ``get_iso_file_url``).

**Recommendation**: split node capabilities by role (a storage-capable
node, a repo-consuming node) or expose narrower role-specific facades
from ``Ceph.get_ceph_object()``. The ``ceph_admin`` mixin pattern is a
proven in-repo template for this split.

D — Dependency Inversion Principle
==================================

**Where it breaks**

* Tests depend on concrete classes: ``Ceph``, ``CephNode`` and
  ``CephAdmin`` are imported directly, with no interface between test
  logic and the framework. Unit-testing a test module requires heavy
  mocking (visible in ``unittests/``).
* The SSH transport is concrete: ``SSHConnectionManager`` embeds
  paramiko, so swapping transports (or recording commands for dry runs)
  means editing the class.
* Dispatch is stringly-typed in two places: suite entries name test
  modules by file name (resolved through ``sys.path`` conventions set up
  in ``run.py``), and ``fetch_method(obj, command)`` couples suite YAML
  strings to method names with a runtime ``NotImplementedError`` as the
  only safety net.

**Where it holds**

* Suite data (YAML) drives ``run.py`` behaviour, so adding tests does
  not require framework changes — the framework depends on a data
  contract, not the other way around.
* ``CephTestManifest`` (``cephci/utils/build_info.py``) abstracts the
  "what are we testing" question behind product/release/build-type
  parameters instead of scattering URL construction through tests.

**Recommendation**: introduce a narrow execution interface (something
like "run command, return output") that ``CephNode`` implements behind,
and let tests depend on that. Type the suite dispatch with an explicit
registry of module names instead of ``sys.path`` side effects.

Priorities
==========

1. **Registry for clouds** (OCP) — small, mechanical, removes the most
   visible if/elif chains.
2. **Split ``run.py`` phases** (SRP) — highest leverage for
   maintainability; the phases already have clear seams
   (``create_nodes``, ``store_cluster_state``, the test loop).
3. **Narrow the ``CephNode`` surface** (ISP/SRP) — enables lighter unit
   tests and stops role-irrelevant code from loading everywhere.
4. **Retire the ``==`` membership overload** (LSP) — low cost, prevents
   subtle bugs in new test code.
5. **Execution-interface abstraction** (DIP) — largest effort; worth
   doing opportunistically as tests are refactored rather than as a
   big-bang rewrite.
