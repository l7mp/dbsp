# E5 - the macrobenchmark: every contender on the same plant

The full end-to-end comparison for the paper: delta-gateway compiled
into its four control-loop architectures (`reconciler` = incremental +
reconciler, `open` = incremental without the reconciler, `sotw` = full
recompute + delta ship via the snapshot jacket, `smith` = incremental +
the Smith dead-time compensator) against **stock envoy-gateway** (recompute on
change, ship deltas) and **stock istiod** (whose Gateway API
implementation is built on krt - Istio's hand-rolled incremental
controller runtime, the intuition-driven counterpart of our principled
DBSP incrementality), all running **out of process against a shared
envtest plant** (a real kube-apiserver + etcd, one fresh plant per grid
point). Every number crosses the same boundaries:

```
            writes (kubeconfig, sharded, 500 qps)          statuses (watch)
   driver -----------------> envtest plant <---------------- driver
                                   ^ v watch / status writes
                        contender (own process, own client)
                                   | xDS
   driver <-- delta-ADS client ----+   (plaintext for dgw, mTLS for EG)
```

Timing contract, identical for every contender: **t0** = driver issues
the mutation, **status** = the object's status lands back at the
driver's watch, **xds** = the delta arrives at the driver's delta-ADS
client connected to the contender's xDS server (actual delivery over
the wire, mTLS included for envoy-gateway - not a self-reported
internal timestamp). The driver, the write path, the plant flags, the
clocks and the convergence predicates are byte-for-byte shared; the
only per-system differences are the xDS transport (envoy-gateway
requires mTLS) and snapshot scoping (envoy-gateway scopes per gateway,
so the driver attaches one client per watched gateway; delta-gateway
serves one wildcard client).

Contenders are spawned by `run.sh`: the delta-gateway controller via
`dbsp ../../apps/dgateway/index.js controller --mode=...`, envoy-gateway
via the serve wrapper (`../eg-harness/`, stock runners at the pinned
upstream commit) pointed at the plant with `EG_KUBECONFIG`, and istiod
as the stock `pilot-discovery` binary (`make istio`) with
`--kubeconfig`, alpha Gateway API kinds on and manual-deployment
gateways (the driver provisions each gateway's workload and its clients
impersonate the gateway proxies - see `../lib/k8sstack.js`).
The apiserver request-audit log attributes every API request to its
author by user agent.

E1/E2 keep everything the artificial in-process setup can answer; E5 is
everything real.

## Workloads

Trace-shaped worlds from `lib/traces.js` (deterministic, seeded):

- `multiregion` - R regions × (1 Gateway + 1 HTTPRoute + 1 Service),
  modeled on a production multi-region L4 trace; one shared
  GatewayClass; scales the GATEWAY dimension. Changesets: region-add /
  region-delete / endpoint-add / endpoint-delete / endpoint-update.
- `sock-shop` - R regions × the Sock Shop reference app (~13
  HTTPRoutes per gateway); scales the ROUTES-PER-GATEWAY dimension.
  Changesets: route-add / route-update / route-delete + the endpoint
  set.

Phases in `run.sh`:

0. **Cold start** (`bench.js`, `--bootstrap auto`) - the preload with
   the loop closed from the first write, up each mode's wall.
1. **Convergence grid** (`bench.js`) - per-changeset write->xds and
   write->status latency plus the preload, per trace × architecture ×
   scale.
2. **Disturbance rejection** (`disturb.js`) - out-of-band status
   tampering through the status subresource; drift vs. an oracle and
   the time each object stays wrong, per architecture (does
   envoy-gateway ever heal?).
3. **Dead time** (`deadtime.js`) - single disturbances against a loop
   whose watch is delayed by `../delayproxy`; status writes per
   disturbance against the dead time, from the reconciler up the smith
   windows.

`probe.js` is the cold-start diagnostic of the controller hosted
in-process on the embedded API server (the smoke point of `make render`).

## Run

```sh
make -C .. envtest eg    # once per machine: control-plane binaries + EG clone
./run.sh                 # fast profile (laptop)
SCALE=full ./run.sh      # paper profile (server)
EG=no ./run.sh           # skip the envoy-gateway points
RENDER=no ./run.sh       # skip chart rendering
```

Progress: `tail -f /tmp/e5.log`. Run at most ONE sweep at a time (fixed
xDS ports, one envtest per point); clean leftovers with
`pkill -9 -x etcd; pkill -9 -x kube-apiserver`.

Single points (plant + contender must be up; see `run.sh` `point()` for
the exact spawn commands):

```sh
../plant/plant -crd-dir ../eg-harness/testdata/crds -gk=false &
KUBECONFIG=/tmp/gw-plant/kubeconfig ../../js/bin/dbsp ../../apps/dgateway/index.js \
    controller --mode=reconciler --xds-address 127.0.0.1:19001 &
../../js/bin/dbsp bench.js --trace=multiregion --regions=18 --system=dgw \
    --mode=reconciler --xds-address=127.0.0.1:19001
```

## Trace notes

The `multiregion` trace models a production multi-region L4 gateway;
the tuples are carried as HTTP listener + HTTPRoute (the operator's
declared surface is HTTP-only) - the topology and the churn model are
the L4 gateway's, and at the control plane the two shapes cost the
same. `multiregion-l4` and `stunner-udp` are accepted as legacy
aliases.

## Parameters

`bench.js` (grid): `--trace`, `--regions`, `--system dgw|eg`,
`--mode reconciler|open|sotw|smith` (must match the running controller),
`--reps`, `--seed`, `--handshake`, `--eg-handshake`, `--xds-address`,
`--timeout-ms`, `--out`.

`disturb.js` adds `--rounds`, `--noise` (tamperings/round, Poisson).

`deadtime.js` (phase 3): the SUT reaches the API server through
`../delayproxy`, which delivers every watch event `--dead-ms` late and
passes everything else through, so the loop has a known dead time and no
other limit. One status is tampered every `1/--rate` seconds, a different
object each time (`--count` in total); the driver records how long each
status stays wrong, and `deadtime_summary.py` joins each point with the
contender's status writes from the request log (writes per disturbance).

## Outputs

- `results/E5-<trace>-<arch>-<changeset>.csv` - grid: xds/status
  median+p95, preload; `<arch>` ∈ reconciler/open/sotw/smith/eg/istio.
- `results/E5-preload-<arch>.csv` - cold start vs. scale.
- `results/E5-disturb-steady.csv` + per-round traces - drift per
  architecture; `results/E5-heal-cdf-*.csv` - the time an object stays
  wrong.
- `results/E5-deadtime.csv` - status writes per disturbance against the
  dead time.
- `results/requests-<point>.log` - the apiserver request-audit log of
  each point.
- `results.org` -> `results.pdf` + `results-*.png` via `../render.sh`.
