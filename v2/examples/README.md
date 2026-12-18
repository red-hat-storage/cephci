# v2 examples

Templates for every configuration file the v2 provisioning CLI consumes
(and one it emits). Copy them to their working location, fill in real
values, and never commit the filled-in copies with credentials.

| file                      | what it is                                   | working location |
|---------------------------|----------------------------------------------|------------------|
| `secrets.yaml.example`    | credentials: SSH keys, provider API keys     | `~/.config/cephci/secrets.yaml` (or `--secrets <path>`) |
| `profile-cloud-ibm.yaml`  | provider profile for IBM Cloud VPC           | `conf/compute/<name>.yaml` |
| `profile-openshift-rh.yaml` | provider profile for OpenShift Virtualization | `conf/compute/<name>.yaml` |
| `sut-ceph.yaml`           | system under test definition (node groups)   | anywhere; pass `--sut <path>` |
| `inventory.example.yaml`  | sample output of `create`, input to `delete` | `runs/<run-id>/inventory.yaml` (emitted) |

## Quickstart

```console
# 1. Install the secrets file
cp v2/examples/secrets.yaml.example ~/.config/cephci/secrets.yaml
$EDITOR ~/.config/cephci/secrets.yaml

# 2. Install a provider profile (IBM Cloud in this example)
mkdir -p conf/compute
cp v2/examples/profile-cloud-ibm.yaml conf/compute/my-lab.yaml
$EDITOR conf/compute/my-lab.yaml

# 3. Create the environment
python -m v2.provision --profile my-lab --sut v2/examples/sut-ceph.yaml create

# 4. Delete it again
python -m v2.provision --profile my-lab --run-id <run-id> delete
```

## Separation of concerns

- **secrets** — *who you are*: credentials only. Machine-local, never committed.
- **profile** — *where VMs land*: VPC/cluster, zones, existing networks,
  known images, common cloud-init. One per lab/region; shared by many runs.
- **SUT config** — *what the test needs*: node groups, counts, roles,
  flavors, storage. Provider-keyed, so the same file deploys on any
  provider.
- **inventory** — *what was created*: the run's bill of materials, used by
  `delete` and downstream deploy/test phases.

Full schemas and design rationale: [docs/provision.md](../../docs/provision.md)
and [v2/README.md](../README.md).
