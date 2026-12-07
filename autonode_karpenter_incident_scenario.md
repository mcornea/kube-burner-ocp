# Karpenter analogue for high-NodePool CAS incidents

This scenario uses the existing `kube-burner-ocp autonode` workload to exercise Karpenter with the two failure shapes reported in OCPBUGS-142416 and OCPBUGS-135209. It tests analogous symptoms; Karpenter does not use the CAS/CAPI binpacking or `DeleteNodes` code paths.

## Failure shapes to model

| CAS incident | Karpenter analogue | Main signal |
|---|---|---|
| OCPBUGS-142416: around 100–250 MachineDeployments and 5.6k–8.7k pending pods; CAS binpacking exceeded its time limit and emitted no scale-up decision, even with QPS/Burst 50/100. | 100 compatible NodePools and a 5,600-pod pending batch. | Does Karpenter create NodeClaims and clear pending pods, or does provisioning stop while eligible capacity remains? |
| OCPBUGS-135209: the same unregistered Machine was repeatedly charged against a CAS node-group target during scale-down. | One controlled NodeClaim registration failure during concurrent provisioning/churn, followed by a PDB-protected voluntary disruption. | Is recovery isolated to the failing NodeClaim, and does Karpenter preserve healthy capacity and respect the PDB? |

## Prerequisites

Use a dedicated performance HCP with Karpenter enabled. Create the test `OpenshiftEC2NodeClass` and wait for AutoNode to reconcile its derived AWS `EC2NodeClass`:

```bash
oc apply -f examples/autonode-incident/openshift-ec2nodeclass.yml
oc wait --for=condition=Ready openshiftec2nodeclass/autonode-incident --timeout=15m
oc wait --for=condition=Ready ec2nodeclass.karpenter.k8s.aws/autonode-incident --timeout=15m
```

The manifest selects subnets and security groups tagged with discovery ID `2ui5ra9ccstd2f4otsogf4c4qcm4jt38`. Confirm that this is the discovery tag on the target cluster's subnets and security groups before applying it. AutoNode creates the derived `EC2NodeClass`; the manifest does not create that AWS-provider resource directly.

Then create 100 NodePools from [nodepool-template.yml](examples/autonode-incident/nodepool-template.yml), named `autonode-incident-001` through `autonode-incident-100`:

```bash
for i in $(seq -w 1 100); do
  sed "s/POOL_ID/${i}/g" examples/autonode-incident/nodepool-template.yml
done | oc apply -f -
```

The template uses the `autonode-incident` EC2NodeClass derived from the manifest above and the on-demand `m6i.xlarge` requirement. Each pool has `limits.cpu: "4"`, capping it at roughly one instance and the test at about 100 instances total. Adjust the instance type and limit together if the test cluster uses a different type.

Wait until all 100 NodePools are Ready and confirm the cluster has no NodeClaims from this test before starting kube-burner. Clean up between phases so old pods and NodeClaims do not change the next result.

All NodePools must have the `autonode: "true"` template label so the workload's NodeClaim latency measurement can find the created claims. For the pending-batch phase, all 100 pools must be compatible with the same pods. Run this phase in a guest with no other schedulable worker pool, so the unpinned pods remain pending for Karpenter to handle.

The 100 NodePool resources are setup for the test; the workload files below create pods and API objects. `autonode` automatically enables the NodeClaim latency measurement when Karpenter CRDs are present.

## Run through the Karpenter wrapper

Use `e2e-benchmarking/workloads/kube-burner-ocp-wrapper/karpenter_run.sh` to launch each phase. Its first argument is the waves-config name without `.yml`; the second is `true` or `false` for churn; the optional third argument sets the churn duration. Run it from the wrapper directory:

```bash
cd ~/git/e2e-benchmarking/workloads/kube-burner-ocp-wrapper
bash karpenter_run.sh waves_karpenter_incident_100pool_pending
```

The script sets kube-burner QPS and Burst to 500, enables GC metrics, sets a 20-minute pod-ready threshold, indexes results in OpenSearch, and writes a timestamped log. It also runs `oc delete co insights` before kube-burner starts, so account for that cluster change when scheduling the run.

The local script invokes `run.sh` with Bash xtrace enabled. Disable xtrace there (`bash -x run.sh` → `bash run.sh`) before running or sharing logs, because xtrace can expose command arguments and environment values.

The wrapper downloads kube-burner-ocp 1.13.2 by default. These scenario waves are embedded in the kube-burner-ocp binary at build time, so the downloaded binary must include them. If the release binary does not contain these wave names, build/package a binary from the branch containing the new configs and set `KUBE_BURNER_URL` to that archive before invoking the wrapper. The wrapper always downloads the binary; setting only `KUBE_DIR` will not select a local build.

## Small end-to-end pilot

Before the full run, create one pilot NodePool from the same template and wait for it to be Ready:

```bash
sed 's/POOL_ID/pilot/g' examples/autonode-incident/nodepool-template.yml | oc apply -f -
oc wait --for=condition=Ready nodepool/autonode-incident-pilot --timeout=15m
```

The [pilot waves file](cmd/config/autonode/waves_karpenter_incident_pilot.yml) creates one 500m pod pinned to that pool, plus one Secret, ConfigMap, Service, Route, and the two NetworkPolicies. Use a kube-burner-ocp binary that embeds this profile and is compatible with the branch's kube-burner dependency, then run it with local indexing:

```bash
KUBECONFIG="$HOME/rosa-create/autonode/hc_kubeconfig" /path/to/kube-burner-ocp autonode \
  --waves-config waves_karpenter_incident_pilot \
  --qps=500 --burst=500 --gc=true --gc-metrics=true \
  --local-indexing --alerting=false --pod-ready-threshold=20m
```

Confirm the pod reaches Ready and the NodeClaim reaches `Ready=True`, then confirm kube-burner garbage-collects the workload namespace. Remove the pilot NodePool and wait for its NodeClaim and node to terminate before creating the 100 test pools:

```bash
oc delete nodepool autonode-incident-pilot
```

This short pilot validates the provisioning and measurement path, not performance. Some scrape-profile queries may return no samples in its brief collection window.

## Phase 1: high-cardinality pending-pod batch

The wrapper command above runs `waves_karpenter_incident_100pool_pending`. It creates 100 workload iterations, each with 56 pods requesting 10m CPU and no single-pool selector: **5,600 pods / 56 requested vCPU total**. Each iteration also creates 10 Secrets, 10 ConfigMaps, 5 Services, 2 Routes, and 2 NetworkPolicies, adding about 2,900 auxiliary objects across the run. This provides both a large pending batch and API write/watch activity while bounding CPU demand and node count.

The wrapper's 500/500 values control kube-burner's workload client; they do not change Karpenter's own client settings. Keep Karpenter settings constant and record them with the run.

The waves generate a large write burst and sustained watch/reconciliation traffic. If the test also needs sustained read pressure, add a fixed-rate GET/LIST client for Pods, Nodes, NodePools, and NodeClaims during the run, keeping its rate identical between repetitions. Record this separately from the kube-burner write load.

## Phase 2: fan out across all 100 pools

Run the fanout config with churn disabled first. Each of its 100 iterations targets a different NodePool and creates six 500m pods. With the one-instance-per-pool limit, this should create up to 100 NodeClaims and stress many independent pool reconciliations.

```bash
bash karpenter_run.sh waves_karpenter_incident_100pool_fanout
```

For the optional churn pass, use the wrapper's built-in profile:

```bash
bash karpenter_run.sh waves_karpenter_incident_100pool_fanout true 7200s
```

That profile churns 50% of iterations, waits 180s after deletion before recreation, and runs for two hours by default. The current `karpenter_run.sh` does not expose the earlier suggested three-cycle/20%/45s profile; use the wrapper's configured values for reproducible runs unless the wrapper is deliberately changed.

## Phase 3: failed registration and PDB behavior

Repeat the fanout run and introduce **one** controlled failure on a newly launched instance before it registers as a Node. Keep the remaining 99 pools available. Do not repeatedly terminate replacement instances; one failure keeps the retry and recovery timing interpretable.

For a separate voluntary-disruption pass, apply [pdb-anchor.yml](examples/autonode-incident/pdb-anchor.yml) after pool 001 has a node. The anchor pod is pinned to that pool and protected by a PDB. Churn the other workload pods and observe whether Karpenter blocks disruption of the anchor node while continuing to manage the other pools.

```bash
oc apply -f examples/autonode-incident/pdb-anchor.yml
```

The registration-failure and PDB passes are separate from the pending-batch run. This makes a stuck NodeClaim, a capacity limit, and a PDB-blocked drain distinguishable in the results. Launch these phases through `karpenter_run.sh` with the applicable fanout config and churn disabled unless churn is the variable being tested.

After collecting results, remove the PDB anchor first, then the generated NodePools. Kube-burner garbage-collects its workload resources by default.

```bash
oc delete -f examples/autonode-incident/pdb-anchor.yml
oc delete nodepools -l perfscale.openshift.io/incident=karpenter-autonode
```

Wait until the test NodePools and their NodeClaims are gone, then delete the `OpenshiftEC2NodeClass`. AutoNode will clean up its derived `EC2NodeClass`:

```bash
oc delete openshiftec2nodeclass autonode-incident
```

## Observe and judge

- **Provisioning:** pending-pod duration, NodeClaim create rate, and `Launched`, `Registered`, `Initialized`, and `Ready` transitions. Record time to first NodeClaim and time until pending pods clear or reach the configured capacity limit.
- **Failure recovery:** failed NodeClaim count, retries, events, controller errors, and whether the failure remains isolated to the selected pool. Healthy NodeClaims should remain available.
- **Disruption:** PDB `disruptionsAllowed`, Karpenter `DisruptionBlocked` events, pod readiness, and nodes stuck cordoned or draining.
- **Control plane:** API request rate and latency by verb/resource, 429/5xx responses, kube-apiserver CPU/memory, and etcd latency. The wave files create API write load; use any additional GET/LIST generator as a separately recorded pressure level.
- **Cloud provider:** Karpenter cloud-provider call duration and errors, so EC2 delays are separated from API-server or controller delays.

Treat the run as evidence for Karpenter resilience if NodeClaims continue to be created while compatible capacity remains, the failed registration is contained, and PDB-protected workloads stay available during voluntary disruption. If the configured NodePool CPU limit is reached, remaining pending pods are expected and should not be counted as a controller failure.

CAS-specific `/convert`, `Machine` OwnerRef, `MachineDeployment` replica decrements, and the CAS `maxBinpackingDuration` are not reproduced by this workload. Report the Karpenter result as an analogous high-pool-count stress test, and retain the CAS incident thresholds as context.
