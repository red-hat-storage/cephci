Architecture
************

CephCI is a distributed test automation framework for evaluating Red Hat Ceph
Storage (and upstream Ceph) builds. A single entry point — ``run.py`` —
provisions virtual machines on a supported cloud, deploys a Ceph cluster on
them, executes the test modules listed in a YAML suite file, and reports the
results.

Component Overview
------------------

``run.py``
    Main entry point. Parses the CLI (docopt), provisions nodes, deploys the
    cluster, executes tests, collects logs and reports results.

``init_suite.py``
    Reads suite YAML files and merges override files into them, producing
    the final list of tests to execute.

``suites/``
    Test suite definitions, one directory per Ceph release (jewel,
    luminous, nautilus, pacific, quincy, reef, squid, tentacle, umbrella)
    plus ``onecloud`` and ``compaction``.

``tests/``
    Test modules. Each module exposes a ``run()`` function that the
    framework invokes; it is not executed by pytest.

``ceph/``
    Framework-level cluster abstractions: ``Ceph`` and ``CephNode`` (SSH
    connection management, roles) in ``ceph.py``, cephadm operation wrappers
    in ``ceph_admin/``, and shared helpers such as ``rados_utils.py`` and
    ``parallel.py``.

``cephci/``
    Orchestration internals: node provisioning (``provision.py``), cleanup,
    cluster configuration and build information utilities. Runtime
    artifacts (``rerun/`` pickles, run logs) are written here.

``compute/``
    Cloud provider implementations: OpenStack (PSI), IBM Cloud, AWS,
    OneCloud, OpenShift Virt and baremetal.

``conf/``
    Cluster topology and inventory YAML files per release and per cloud.

``cli/``
    docopt-based CLI helpers for cluster operations.

``utility/``
    Cross-cutting helpers: logging, retries, sosreport, Polarion reporting.

``unittests/``
    Unit tests executed by the tox gate (``pytest unittests``). They mirror
    the top-level package layout.

``pipeline/``
    Jenkins pipeline definitions that drive CI runs.

Framework Classes and Objects
-----------------------------

The object model lives in ``ceph/ceph.py`` and ``ceph/ceph_admin/``. Tests
receive instances of these classes through the ``run()`` entry point and use
them to inspect and drive the cluster.

Cluster and node objects (ceph/ceph.py)
========================================

``Ceph``
    Representation of a Ceph cluster: a name, the list of ``CephNode``
    objects and the RHCS version under test. It is the object passed to
    every test as ``ceph_cluster``. Role-based accessors such as
    ``get_nodes(role)``, ``get_ceph_object(role)`` and
    ``get_ceph_objects(role)`` return the matching nodes/objects, and
    helpers like ``get_osd_device()``, ``get_node_by_hostname()`` and
    ``get_cluster_networks()`` answer cluster-level questions.

``CephNode``
    A single cluster node: addresses (IPv4/IPv6 with ``use_ipv6`` for
    dual-stack OpenStack), hostname, ``RolesContainer`` role and the
    attached ``NodeVolume`` devices. Authentication is key-based only.
    Its most used method is ``exec_command()``, which runs a command over
    SSH and returns ``(stdout, stderr)`` — or the exit code when
    ``long_running`` is set — raising ``CommandFailed`` when ``check_ec``
    is enabled and the exit code is non-zero. It also provides file
    upload/download helpers, LVM creation for OSD devices, firewall
    configuration and repository setup. ``__getstate__``/``__setstate__``
    make it picklable, which is what the ``--store``/``--reuse`` workflow
    serializes.

``SSHConnectionManager``
    The paramiko connection layer behind ``CephNode``. Password
    authentication is deliberately unsupported — every host must authorize
    the runner's public key. Connections carry an outage timeout with
    automatic retry.

``RolesContainer``
    Holds one or more roles for a node. It is iterable, and the ``==``
    operator behaves like ``in`` — ``node.role == "osd"`` is true when the
    node has the ``osd`` role among possibly several others.

``NodeVolume``
    A disk attached to a node, with ``FREE``/``ALLOCATED`` status. OSD
    creation draws from the node's free volumes.

Exceptions
    ``CommandFailed`` (non-zero exit code with ``check_ec``),
    ``TimeoutException``, ``SocketTimeoutException`` and
    ``ResourceNotFoundError`` are the framework's error vocabulary; tests
    catch these to assert failure conditions.

Ceph object model
=================

``CephObject`` is a thin proxy that binds a role to a ``CephNode`` and
exposes ``exec_command``. The framework specialises it as:

* ``CephDemon`` — a daemon instance (mon, mgr, rgw, mds, nfs, grafana),
  tracking whether it is containerized.
* ``CephOsd`` — an OSD tied to a specific device; the factory allocates a
  free ``NodeVolume`` for it.
* ``CephClient`` and ``CephInstaller`` — the client and installer roles.

``CephObjectFactory`` maps a role string to the right class
(``DEMON_ROLES`` are mon/osd/mgr/rgw/mds/nfs/grafana; unknown roles fall
back to a generic ``CephObject``). ``Ceph.get_ceph_object(role)`` is the
usual way tests obtain these.

cephadm interface (ceph/ceph_admin/)
====================================

``CephAdmin`` glues the cephadm CLI to CephCI. It is composed of
``BootstrapMixin``, ``ShellMixin`` and ``RegistryLoginMixin`` and wraps a
``Ceph`` cluster plus the test ``config``. Operation wrappers
(``bootstrap``, ``host``, ``osd``, ``mon``, ``rgw``, ...) render Jinja
service specs from ``jinja_templates/`` and execute the commands on the
installer node. Suite entries dispatch to these wrappers via
``fetch_method()`` using the ``ceph.<module>`` key, which is how a single
test module can drive arbitrary cluster operations. ``CephCLI`` extends
``CephAdmin`` for direct ``ceph`` CLI access.

Supporting objects
==================

* ``WinNode`` (``ceph/clients.py``) — a Windows iSCSI initiator node.
  It is the one exception to key-based authentication, connecting with a
  password over PowerShell.
* ``CephTestManifest`` (``cephci/utils/build_info.py``) — describes the
  artifact under test: product (community/redhat/ibm), release, build
  type and platform, resolved from the QE ceph manifest.
* ``Log`` (``utility/log.py``) — the logging wrapper used across the
  framework and tests.

High-Level Workflows
--------------------

Suite execution (run.py)
========================

1. **Argument parsing** — ``run.py`` parses its CLI with docopt. The main
   inputs are the Ceph build/release, the OS platform, the cluster
   configuration file, the inventory file, the cloud credentials and one or
   more suite files.

2. **Suite resolution** — ``init_suite`` reads each suite YAML and merges any
   override files found next to it (``overrides.yaml`` keyed by test index),
   producing the ordered list of tests to run.

3. **Node provisioning** — unless ``--reuse`` or ``--cleanup`` is given,
   ``create_nodes()`` dispatches to the selected cloud (``--cloud
   <openstack|ibmc|aws|baremetal|onecloud|ocpvirt>``) to create the VMs and
   volumes described by the cluster configuration and inventory files, then
   wraps them in ``CephNode`` objects with managed SSH connections.

4. **Cluster state handling** — with ``--store``, the deployed cluster state
   is pickled under ``rerun/`` in the working directory. A later run with ``--reuse <file>``
   skips provisioning, unpickles the nodes and reconnects to them, allowing
   additional suites to run against an existing cluster. ``--skip-cluster``
   runs tests against an already-deployed cluster.

5. **Test execution** — the ``tests/<subdir>`` directories are appended to
   ``sys.path`` and each suite entry is imported with
   ``importlib.import_module()`` and invoked as
   ``test_mod.run(ceph_cluster=..., config=..., ...)``. The suite entry's
   ``config`` block is merged with run-level settings (build, base_url,
   cloud-type, custom config) and passed to the test. ``abort-on-fail`` on an
   entry stops the suite when the test fails; ``parallel`` runs a test's
   sub-tasks concurrently across nodes.

6. **Reporting and teardown** — per-test logs are written to a run directory,
   and results are reported via xunit files, Polarion (``--post-results``)
   and email. On failure, coredumps and ``/var/log`` archives are collected,
   and ``--cleanup=name`` releases the cloud resources.

Deployment
==========

Deployment itself is performed by the suite's early test modules rather than
by a dedicated framework phase:

* **cephadm installs** — ``tests/cephadm/`` modules drive the cephadm
  workflow (prepare host, bootstrap, orch apply) through the wrappers in
  ``ceph/ceph_admin/``, which render Jinja specs (``jinja_templates/``) and
  run commands on the nodes.
* **ansible installs** — ``tests/ceph_ansible/`` drives the ceph-ansible
  playbooks for older releases.

Because deployment is part of the suite, an override file can change the
cluster shape or installer behaviour without touching the framework.

Provisioning workflow
=====================

``cephci/provision.py`` and ``ceph/utils.py`` implement the provider-neutral
provisioning loop. For each node described in the cluster configuration the
framework calls the provider module in ``compute/``, waits for SSH
reachability, attaches the requested volumes (OSDs get additional data disks
per the ``osd`` role), distributes the SSH keys and applies role-based
initial setup. The provider modules also implement the matching ``cleanup``
functions used by ``--cleanup`` and by the Jenkins pipelines.

Cleanup and re-runs
===================

* ``--cleanup=<name>`` tears down every resource tagged with the instance
  name prefix across the chosen cloud.
* ``--store`` / ``--reuse`` allow a cluster to be deployed once and reused
  for several suite runs, which is the common pattern when iterating on
  tests or debugging a failure.

Where to go next
----------------

* ``getting_started.rst`` — installation, configuration and example runs.
* ``development_guidelines.rst`` — design principles for test development.
* The repository's ``CLAUDE.md`` — commands and workflow rules for working
  on CephCI itself.
* ``solid_assessment.rst`` — how well the framework follows the design
  principles described in the development guidelines.
