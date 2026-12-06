#!/usr/bin/env bash
# E5 sweep: the macrobenchmark. Every contender  -  delta-gateway in its
# four architectures (reconciler / open / sotw / smith) and stock envoy-gateway - runs
# OUT OF PROCESS against a fresh shared envtest plant (kube-apiserver +
# etcd) per grid point, driven and measured by the same driver: k8s writes
# through the plant kubeconfig, statuses watched back from the plant, xDS
# tapped with our delta-ADS clients at the contender's server. The
# apiserver request-audit log counts the writes of each contender.
#
#   ./run.sh            fast profile (laptop)
#   SCALE=full ./run.sh paper profile (server)
#   EG=no ./run.sh      skip the envoy-gateway points
#   RENDER=no ./run.sh  skip chart rendering
#   KEEP_RESULTS=yes    keep results/ (partial re-runs: delete the files
#                       being re-measured first, or their rows duplicate)
#
# Phases: 0 cold start, 1 convergence grid, 2 disturbance rejection,
# 3 dead time, 4 derived tables + render.
set -eu
cd "$(dirname "$0")"

DBSP="${DBSP:-../../js/bin/dbsp}"
[ -x "$DBSP" ] || { echo "dbsp binary not found at $DBSP - run 'make build' first (or set DBSP)" >&2; exit 1; }
SCALE="${SCALE:-fast}"
RENDER="${RENDER:-yes}"
EG="${EG:-yes}"
EG_ROOT="${EG_ROOT:-../.cache/envoy-gateway}"
ISTIO="${ISTIO:-yes}"
ISTIO_ROOT="${ISTIO_ROOT:-../.cache/istio}"
ISTIO_BIN="${ISTIO_BIN:-$ISTIO_ROOT/bin/pilot-discovery}"
HARNESS=../plant/plant
CRD_DIR=../eg-harness/testdata/crds
PLANT_DIR=/tmp/gw-plant
EG_SERVE_DIR=/tmp/eg-serve
PROGRESS=/tmp/e5.log

if [ "$SCALE" = full ]; then
    RS_L4="${RS_L4:-18 40 73 150 270 520 1000 2000 4000 7000 10000}"
    # sotw is quadratic: the trend is established by 520 and r >= 1000 is a
    # proven 30-minute timeout per point.
    RS_SOTW="${RS_SOTW:-18 40 73 150 270 520}"
    RS_SHOP="${RS_SHOP:-5 10 15 22 32 44 54 68 82 100}"
    RS_EG="${RS_EG:-18 40 73 150 270 520 1000 2000 4000 7000 10000}"
    RS_ISTIO="${RS_ISTIO:-18 40 73 150 270 520 1000 2000 4000 7000 10000}"
    RS_COLD="${RS_COLD:-18 73 270 520}"
    REPS="${REPS:-15}" REPS_SOTW="${REPS_SOTW:-3}" REPS_EG="${REPS_EG:-10}"
    # The dual-rate Smith window sweep, in seconds of wall time (the SUT
    # takes --smith-window in ms; the 1 s read-out clock quantizes it): a
    # window of K seconds absorbs bursts of up to K x 50 qps commands
    # silently. The window is the anti-windup lever, so the grid carries
    # one line per window.
    # SMITH_K_DEFAULT is the window of the smith points of the grid and
    # the cold start.
    SMITH_KS="${SMITH_KS:-1 2 3 5 10}"
    SMITH_K_DEFAULT="${SMITH_K_DEFAULT:-10}"
    DISTURB_R="${DISTURB_R:-30}" ROUNDS="${ROUNDS:-300}" NOISES="${NOISES:-0.1 0.3 1}"
    DEADS="${DEADS:-0 250 500 1000 2000}" DEAD_KS="${DEAD_KS:-1 2 5}" DEAD_COUNT="${DEAD_COUNT:-150}"
    TIMEOUT="${TIMEOUT:-1800000}" RUN_TIMEOUT="${RUN_TIMEOUT:-10800}"
else
    RS_L4="${RS_L4:-5 18 73}"
    RS_SOTW="${RS_SOTW:-5 18}"
    RS_SHOP="${RS_SHOP:-2 5}"
    RS_EG="${RS_EG:-5 18}"
    RS_ISTIO="${RS_ISTIO:-5 18}"
    RS_COLD="${RS_COLD:-5 18}"
    REPS="${REPS:-8}" REPS_SOTW="${REPS_SOTW:-3}" REPS_EG="${REPS_EG:-5}"
    DISTURB_R="${DISTURB_R:-10}" ROUNDS="${ROUNDS:-50}" NOISES="${NOISES:-0.3}"
    DEADS="${DEADS:-0 500}" DEAD_KS="${DEAD_KS:-1 3}" DEAD_COUNT="${DEAD_COUNT:-30}"
    TIMEOUT="${TIMEOUT:-120000}" RUN_TIMEOUT="${RUN_TIMEOUT:-1800}"
    SMITH_KS="${SMITH_KS:-1 3}"
    SMITH_K_DEFAULT="${SMITH_K_DEFAULT:-2}"
fi

# The batch bootstrap: the dgw contenders start with --bootstrap manual
# (the loop open) and close the loop by themselves once their inputs have
# been quiet for the switch period, so the steady-state phases never see
# the cold-start transient; the driver waits the switch out. SUT_BOOTSTRAP=
# auto starts them with the loop closed from the first write: the
# cold-start measurement of phase 0. The switch period is two windows, at
# least 15 s. SHOP=yes adds the sock-shop sweeps.
SUT_BOOTSTRAP="${SUT_BOOTSTRAP:-manual}"
SHOP="${SHOP:-no}"
# The actuator the dgw contenders write through: the plain Kubernetes
# connector (every emitted change is a write; the paper's actuator) unless
# SUT_PLAIN_K8S is empty, which leaves the production default (re-emissions
# composed into one write per object and absorbed once written). smith is
# the dual-rate Smith: SMITH_KS is the window ladder of the disturbance
# phase (seconds), SMITH_K_DEFAULT the window of the grid and the cold start.
SUT_PLAIN_K8S="${SUT_PLAIN_K8S-yes}"
# The dgw contenders' client budget during the disturbance phase:
# client-go's default 5 QPS with an equal burst (the grid and the cold
# start keep the operator-scale default).
DISTURB_QPS="${DISTURB_QPS:-5}"
DISTURB_BURST="${DISTURB_BURST:-$DISTURB_QPS}"
# A cold-start point runs to COLD_TIMEOUT seconds of wall clock; the first
# size that does not finish is the mode's wall.
# The dead-time phase: DEADS is the ladder of the watch delay (ms), DEAD_KS
# the smith windows (seconds), DEAD_COUNT disturbances per point at
# DEAD_RATE per second, the contenders at DEAD_QPS so that the client
# budget adds no delay of its own. The disturbances cycle through the
# statused objects, so an object is hit again after (2 x DISTURB_R) /
# DEAD_RATE seconds: keep that above the largest window plus dead time.
DEAD_RATE="${DEAD_RATE:-5}"
DEAD_QPS="${DEAD_QPS:-1000}"
COLD_TIMEOUT="${COLD_TIMEOUT:-$RUN_TIMEOUT}"
note() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$PROGRESS"; }

if [ "${KEEP_RESULTS:-no}" != yes ]; then
    rm -f results/*.csv results/requests-*.log
fi
mkdir -p results
: > "$PROGRESS"

# --- Provisioning: the plant launcher, the EG clone + serve binary. ---
[ -x "$HARNESS" ] || (cd ../plant && GOWORK=off go build -o plant .)
[ -x ../delayproxy/delayproxy ] || (cd ../delayproxy && GOWORK=off go build -o delayproxy .)
export KUBEBUILDER_ASSETS="${KUBEBUILDER_ASSETS:-$(ls -d "$HOME"/.local/share/kubebuilder-envtest/k8s/*-linux-amd64 | sort -V | tail -1)}"
EG_BIN="$EG_ROOT/benchmarks/delta/delta.test"
if [ "$EG" = yes ]; then
    if [ ! -d "$EG_ROOT/.git" ]; then
        note "provisioning envoy-gateway clone (make eg)"
        make -C .. eg
    else
        # Refresh the harness overlay so eg-harness edits take effect.
        rm -rf "$EG_ROOT/benchmarks/delta"
        mkdir -p "$EG_ROOT/benchmarks"
        cp -a ../eg-harness "$EG_ROOT/benchmarks/delta"
    fi
    note "building the envoy-gateway serve binary"
    (cd "$EG_ROOT" && GOWORK=off go test -c -tags benchmark -o benchmarks/delta/delta.test ./benchmarks/delta)
fi
if [ "$ISTIO" = yes ] && [ ! -x "$ISTIO_BIN" ]; then
    note "provisioning istio (make istio)"
    make -C .. istio
fi

# --- Plant / SUT lifecycle. Every grid point gets a fresh plant. ---
PLANT_PID="" SUT_PID="" PROXY_PID=""
XDS_SEQ=0

cleanup() {
    touch $PLANT_DIR/stop $EG_SERVE_DIR/stop 2>/dev/null || true
    pkill -x pilot-discovery 2>/dev/null || true
    [ -n "$SUT_PID" ] && kill "$SUT_PID" 2>/dev/null || true
    [ -n "$PROXY_PID" ] && kill "$PROXY_PID" 2>/dev/null || true
    sleep 2
    [ -n "$PLANT_PID" ] && kill "$PLANT_PID" 2>/dev/null || true
    pkill -x delta.test 2>/dev/null || true
    sleep 1
    pkill -9 -x etcd 2>/dev/null || true
    pkill -9 -x kube-apiserver 2>/dev/null || true
    # A hard-killed control plane leaves its etcd data dir behind
    # (~130 MB per plant  -  a full sweep exhausts /tmp without this).
    rm -rf /tmp/k8s_test_framework_* 2>/dev/null || true
    PLANT_PID="" SUT_PID="" PROXY_PID=""
}
trap cleanup EXIT

boot_plant() {
    local sysmode=$1 label=$2
    rm -rf $PLANT_DIR $EG_SERVE_DIR
    # The istiod points add istio's own config CRDs and its root namespace.
    local extra=""
    if [ "$sysmode" = istio ]; then
        extra="-extra-crd-dir $ISTIO_ROOT/manifests/charts/base/files/crd-all.gen.yaml -create-ns istio-system"
    fi
    PLANT_DIR=$PLANT_DIR $HARNESS -crd-dir $CRD_DIR -gk=false $extra \
        > "/tmp/e5-plant-$label.log" 2>&1 &
    PLANT_PID=$!
    for i in $(seq 1 120); do [ -f $PLANT_DIR/handshake.json ] && break; sleep 1; done
    [ -f $PLANT_DIR/handshake.json ] || { note "plant failed, see /tmp/e5-plant-$label.log"; return 1; }
}

# start_sut <sysmode> <label>: spawn the contender against the plant.
# Sets SUT_PID and XDS_PORT/XDS_ADDR.
# switch_quiet is the switch period of a point, in ms: two windows, at
# least 15 s; the controller and the driver both take it.
switch_quiet() {
    local quiet=15000
    if [ -n "${SUT_SMITH_K:-}" ] && [ $((SUT_SMITH_K * 2000)) -gt 15000 ]; then quiet=$((SUT_SMITH_K * 2000)); fi
    echo $quiet
}

start_sut() {
    local sysmode=$1 label=$2
    XDS_SEQ=$((XDS_SEQ + 1))
    XDS_PORT=$((19000 + XDS_SEQ % 500))
    XDS_ADDR="127.0.0.1:$XDS_PORT"
    # A point with DEAD_MS set runs the contender behind the delay proxy:
    # every watch event reaches it DEAD_MS late, everything else passes
    # through untouched. The proxy holds the plant credentials, so the
    # contender's kubeconfig carries none.
    local kubeconfig=$PLANT_DIR/kubeconfig
    if [ -n "${DEAD_MS:-}" ]; then
        local proxy_port=$((20000 + XDS_SEQ % 500))
        ../delayproxy/delayproxy -listen "127.0.0.1:$proxy_port" -kubeconfig $PLANT_DIR/kubeconfig \
            -delay "${DEAD_MS}ms" > "/tmp/e5-proxy-$label.log" 2>&1 &
        PROXY_PID=$!
        kubeconfig=$PLANT_DIR/kubeconfig-sut
        cat > $kubeconfig <<EOF
apiVersion: v1
kind: Config
clusters:
- cluster:
    server: http://127.0.0.1:$proxy_port
  name: plant
contexts:
- context:
    cluster: plant
    user: plant
  name: plant
current-context: plant
users:
- name: plant
  user: {}
EOF
        sleep 0.5
    fi
    if [ "$sysmode" = eg ]; then
        # exec keeps $! pointing at delta.test itself (the kill's
        # target), not an intermediate subshell.
        (cd "$EG_ROOT/benchmarks/delta" && \
            EG_SERVE_DIR=$EG_SERVE_DIR EG_KUBECONFIG=$PLANT_DIR/kubeconfig \
            exec ./delta.test -test.run TestServe -test.timeout 6h) \
            > "/tmp/e5-eg-$label.log" 2>&1 &
        SUT_PID=$!
        for i in $(seq 1 120); do [ -f $EG_SERVE_DIR/handshake.json ] && break; sleep 1; done
        [ -f $EG_SERVE_DIR/handshake.json ] || { note "eg serve failed, see /tmp/e5-eg-$label.log"; return 1; }
    elif [ "$sysmode" = istio ]; then
        # Stock pilot-discovery as a pure controller process: Gateway API
        # alpha kinds on (TCPRoute), the deployment controller off (manual
        # gateway mode: the driver provisions the per-gateway Services), no
        # webhook patching, telemetry providers off (their filter configs
        # are istio-proprietary protos), and the push debounce OFF  -  istiod
        # ships a 100 ms debounce floor in front of every xDS push, and the
        # benchmark measures its best case (set ISTIO_DEBOUNCE to restore
        # the as-deployed floor). Ports: xDS-over-gRPC on 15010
        # (plaintext), readiness on 8080.
        printf 'defaultProviders:\n  metrics: []\n' > /tmp/e5-meshconfig.yaml
        env KUBECONFIG=$kubeconfig \
            PILOT_ENABLE_ALPHA_GATEWAY_API=true \
            PILOT_ENABLE_GATEWAY_API_DEPLOYMENT_CONTROLLER=false \
            VALIDATION_WEBHOOK_CONFIG_NAME= INJECTION_WEBHOOK_CONFIG_NAME= \
            CLUSTER_ID=Kubernetes \
            PILOT_DEBOUNCE_AFTER="${ISTIO_DEBOUNCE:-0ms}" \
            PILOT_DEBOUNCE_MAX="${ISTIO_DEBOUNCE_MAX:-0ms}" \
            "$ISTIO_BIN" discovery --kubeconfig $kubeconfig \
            --meshConfig /tmp/e5-meshconfig.yaml \
            ${SUT_QPS:+--kubernetesApiQPS "$SUT_QPS"} ${SUT_BURST:+--kubernetesApiBurst "$SUT_BURST"} \
            > "/tmp/e5-istiod-$label.log" 2>&1 &
        SUT_PID=$!
        XDS_ADDR="127.0.0.1:15010"
        for i in $(seq 1 300); do curl -fs 127.0.0.1:8080/ready >/dev/null 2>&1 && break; sleep 1; done
        curl -fs 127.0.0.1:8080/ready >/dev/null 2>&1 || { note "istiod failed, see /tmp/e5-istiod-$label.log"; return 1; }
    else
        KUBECONFIG=$kubeconfig $DBSP ../../apps/dgateway/index.js controller \
            --mode "$sysmode" --xds-address "$XDS_ADDR" \
            ${SUT_QPS:+--qps "$SUT_QPS"} ${SUT_BURST:+--burst "$SUT_BURST"} ${SUT_SMITH_K:+--smith-window "$((SUT_SMITH_K * 1000))"} \
            ${SUT_TICK:+--tick-period "$SUT_TICK"} \
            --bootstrap "$SUT_BOOTSTRAP" --switch-quiet-ms "$(switch_quiet)" ${SUT_PLAIN_K8S:+--plain-k8s-connector} \
            > "/tmp/e5-dgw-$label.log" 2>&1 &
        SUT_PID=$!
        sleep 2
        # Behind the delay proxy the controller lists late: wait for its
        # xDS server before the driver connects.
        for i in $(seq 1 300); do (exec 3<>"/dev/tcp/127.0.0.1/$XDS_PORT") 2>/dev/null && break; sleep 1; done
    fi
}

# point <script> <sysmode> <label> <driver args...>: one grid point on a
# fresh plant. Returns the driver's exit status (nonzero on a convergence
# timeout or a run-timeout kill), so callers can abort a sweep at the wall.
point() {
    local script=$1 sysmode=$2 label=$3
    shift 3
    local system=dgw
    case $sysmode in eg|istio) system=$sysmode ;; esac
    note "point $label: booting plant..."
    boot_plant "$sysmode" "$label" || return 0
    start_sut "$sysmode" "$label" || { cleanup; trap cleanup EXIT; return 0; }
    local quiet
    quiet=$(switch_quiet)
    echo ">>> $script $label $*" | tee -a "$PROGRESS"
    timeout -k 30 "$RUN_TIMEOUT" "$DBSP" "$script" \
        --system="$system" --mode="$sysmode" --timeout-ms="$TIMEOUT" \
        --handshake=$PLANT_DIR/handshake.json --eg-handshake=$EG_SERVE_DIR/handshake.json \
        --xds-address="$XDS_ADDR" \
        --switch-quiet-ms="$quiet" --bootstrap="$SUT_BOOTSTRAP" "$@" 2>&1 |
        grep -iE "E5 |preload:|bootstrap:|converged|STATS |RUNTIME ERROR|error" | grep -v "channel full" | tee -a "$PROGRESS"
    local rc=${PIPESTATUS[0]}
    cp $PLANT_DIR/apiserver-requests.log "results/requests-$label.log" 2>/dev/null || true
    cleanup
    trap cleanup EXIT
    sleep 1
    if [ "$rc" -ne 0 ]; then
        note "point $label FAILED (rc=$rc)"
        return 1
    fi
    return 0
}

# dnf <context> <mode> <k> <scale> <outcome>: record a point the sweep could
# not complete (outcome timeout) or did not attempt (outcome skipped); the
# results doc renders this file as the feasibility table.
dnf() {
    if [ ! -f results/E5-DNF.csv ]; then
        echo "context,mode,k,scale,outcome" > results/E5-DNF.csv
    fi
    echo "$1,$2,$3,$4,$5" >> results/E5-DNF.csv
}

# sweep <script> <sysmode> <mode_label> <label_prefix> <trace> <reps> <k> <variant> <scales...>:
# an ascending scale sweep with early abort. The first failed point marks
# the wall; every larger scale is recorded as skipped, not run. A nonempty
# k starts the smith SUT with that window; a nonempty variant suffixes the
# driver's mode label (and so its CSV names) with -<variant>, so the
# default smith window keeps the plain "smith" line the charts reference.
sweep() {
    local script=$1 sysmode=$2 mlabel=$3 lprefix=$4 trace=$5 reps=$6 k=$7 variant=$8
    shift 8
    local failed=""
    local r
    for r in "$@"; do
        if [ -n "$failed" ]; then
            dnf "$trace" "$mlabel" "${k:-1}" "$r" skipped
            continue
        fi
        if ! SUT_SMITH_K=$k point "$script" "$sysmode" "$lprefix-r$r" \
                --trace="$trace" --regions="$r" --reps="$reps" ${variant:+--variant="$variant"}; then
            dnf "$trace" "$mlabel" "${k:-1}" "$r" timeout
            failed=1
        fi
    done
}

MODES="${MODES:-reconciler smith}"
[ "$EG" = yes ] && MODES="$MODES eg"
[ "$ISTIO" = yes ] && MODES="$MODES istio"
note "=== phase 0: cold start, loop closed from the first write (reconciler, smith at $SMITH_K_DEFAULT s; regions: $RS_COLD) ==="
# cold_sweep runs the closed-from-the-first-write cold start of one mode up
# its wall: the first point that times out ends the line (the larger ones
# are recorded as skipped in the feasibility table).
cold_sweep() {
    local sysmode=$1 mlabel=$2 k=$3 variant=$4
    local failed="" r
    for r in $RS_COLD; do
        if [ -n "$failed" ]; then
            dnf cold-start "$mlabel" "${k:-1}" "$r" skipped
            continue
        fi
        if ! RUN_TIMEOUT=$COLD_TIMEOUT SUT_BOOTSTRAP=auto SUT_SMITH_K=$k point bench.js "$sysmode" "cold-$mlabel-r$r" \
                --trace=multiregion --regions="$r" --reps=1 --variant="$variant"; then
            dnf cold-start "$mlabel" "${k:-1}" "$r" timeout
            failed=1
        fi
    done
}
cold_sweep reconciler reconciler "" cold
cold_sweep smith smith "$SMITH_K_DEFAULT" cold

# --- Phase 1: the convergence grid, every contender bootstrapped in manual
# mode; smith at its default window (the window does not touch reaction
# latency; the ladder is phase 2). ---
note "=== phase 1: convergence grid (modes: $MODES, smith window: $SMITH_K_DEFAULT s) ==="
for m in $MODES; do
    case $m in
        sotw)  rs=$RS_SOTW;  reps=$REPS_SOTW ;;
        eg)    rs=$RS_EG;    reps=$REPS_EG ;;
        istio) rs=$RS_ISTIO; reps=$REPS_EG ;;
        *)     rs=$RS_L4;    reps=$REPS ;;
    esac
    k=""
    [ "$m" = smith ] && k=$SMITH_K_DEFAULT
    sweep bench.js "$m" "$m" "mr-$m" multiregion "$reps" "$k" "" $rs
done
if [ "$SHOP" = yes ]; then
for m in $MODES; do
    case $m in
        sotw)     reps=$REPS_SOTW ;;
        eg|istio) reps=$REPS_EG ;;
        *)        reps=$REPS ;;
    esac
    k=""
    [ "$m" = smith ] && k=$SMITH_K_DEFAULT
    sweep bench.js "$m" "$m" "shop-$m" sock-shop "$reps" "$k" "" $RS_SHOP
done
fi

# --- Phase 2: disturbance rejection (status tampering) at the realistic
# client budget: the contenders, and the window ladder of smith over
# SMITH_KS (the reconciler is the ladder's K = 0), what each window costs
# in re-emissions and in blindness. ---
DISTURB_MODES="${DISTURB_MODES:-reconciler}"
[ "$EG" = yes ] && DISTURB_MODES="$DISTURB_MODES eg"
[ "$ISTIO" = yes ] && DISTURB_MODES="$DISTURB_MODES istio"
note "=== phase 2: disturbance rejection (modes: $DISTURB_MODES, smith windows: $SMITH_KS; SUT at $DISTURB_QPS QPS) ==="
disturb_points() {
    local sysmode=$1 k=$2 variant=$3 l
    for l in $NOISES; do
        SUT_QPS=$DISTURB_QPS SUT_BURST=$DISTURB_BURST SUT_SMITH_K=$k point disturb.js "$sysmode" "disturb-${variant:-$sysmode}-l$l" \
            --trace=multiregion --regions="$DISTURB_R" --rounds="$ROUNDS" --noise="$l" ${variant:+--variant="$variant"} || true
    done
}
for m in $DISTURB_MODES; do
    disturb_points "$m" "" ""
done
for K in $SMITH_KS; do
    disturb_points smith "$K" "k$K"
done

# --- Phase 3: dead time. Single disturbances at a fixed rate against a
# loop whose watch is delayed by the proxy, from the reconciler up the
# DEAD_KS windows; phase 4 counts each point's status writes from the
# request-audit log (writes per disturbance: one is exactly-once
# actuation). envoy-gateway has no point: it corrects no disturbance. ---
note "=== phase 3: dead time (dead times: $DEADS ms; windows: 0 $DEAD_KS; $DEAD_RATE disturbances/s) ==="
dead_point() {
    local sysmode=$1 k=$2 variant=$3 D
    for D in $DEADS; do
        DEAD_MS=$D SUT_QPS=$DEAD_QPS SUT_BURST=$DEAD_QPS SUT_SMITH_K=$k point deadtime.js "$sysmode" "dt-${variant:+smith-}${variant:-$sysmode}-d$D" \
            --trace=multiregion --regions="$DISTURB_R" --dead-ms="$D" --window-ms=$((${k:-0} * 1000)) \
            --rate="$DEAD_RATE" --count="$DEAD_COUNT" ${variant:+--variant="$variant"} || true
    done
}
dead_point reconciler "" ""
for K in $DEAD_KS; do
    dead_point smith "$K" "k$K"
done
[ "$ISTIO" = yes ] && dead_point istio "" ""

# --- Phase 4: derived chart tables. ---
# Preload (cold start): per architecture (smith window variants included)
# from the region-add CSVs (regions, preload_ms).
for f in results/E5-multiregion-*-region-add.csv; do
    [ -f "$f" ] || continue
    m=${f#results/E5-multiregion-}
    m=${m%-region-add.csv}
    awk -F, 'NR==1 {print "regions,preload_ms"} NR>1 {print $1","$7}' "$f" \
        > "results/E5-preload-$m.csv"
done
# Per-trace preload from the raw rows the driver writes before its
# changesets: E5-preload-<trace>-<mode>.csv keeps the cold start of the
# points whose changesets then timed out.
if [ -f results/E5-preload-raw.csv ]; then
    awk -F, 'NR>1 {
        f = "results/E5-preload-" $1 "-" $2 ".csv"
        if (!(f in seen)) { print "regions,preload_ms" > f; seen[f] = 1 }
        print $3 "," $4 >> f
    }' results/E5-preload-raw.csv
fi
# The feasibility table renders from E5-DNF.csv; guarantee it exists and
# derive the walls (the first timeout per line; skipped tails elided).
if [ ! -f results/E5-DNF.csv ]; then
    echo "context,mode,k,scale,outcome" > results/E5-DNF.csv
fi
awk -F, 'NR==1 || $5=="timeout"' results/E5-DNF.csv > results/E5-walls.csv
python3 heal_summary.py results | tee -a "$PROGRESS" || true
# Dead time: join the restore times with the per-point status writes of
# the contender from the request logs.
python3 deadtime_summary.py results | tee -a "$PROGRESS" || true

if [ "$RENDER" = yes ]; then
    ../render.sh results.org
fi
note "E5 sweep DONE; results in results/ (cold start + grid + disturb + dead time + request logs)"
