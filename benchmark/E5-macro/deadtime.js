// E5 dead time: single disturbances against a loop with a known dead time.
//
// run.sh places a proxy (../delayproxy) between the controller under test
// and the API server that delivers every watch event late by a fixed
// amount, so the controller observes every change, its own writes
// included, after the dead time; its writes are not delayed, and the
// driver talks to the API server directly. After the world converges,
// this driver overwrites the status of one object at a fixed rate, a
// different object every time, and records how long each status stays
// wrong. The apiserver request log gives the number of status writes the
// controller issued per disturbance (deadtime_summary.py): one is
// exactly-once actuation.
//
// Usage:
//   dbsp deadtime.js --system=dgw|istio --mode=reconciler|smith
//                    --dead-ms=<ms> [--window-ms=<ms>] [--rate=5] [--count=150]
//                    [--trace=multiregion] [--regions=30] [--out=results]

const minimist = require("minimist");
const fs = require("fs");
const { csvAppend, mulberry32 } = require("../lib/measure.js");
const { K8sStack, TAMPER_KINDS } = require("../lib/k8sstack.js");
const dgw = require("../lib/dgwstack.js");
const traces = require("../lib/traces.js");

const argv = minimist(process.argv.slice(2), {
  string: ["trace", "system", "mode", "variant", "out", "handshake", "eg-handshake", "xds-address", "bootstrap"],
  default: {
    trace: "multiregion-l4",
    regions: 10,
    system: "dgw",
    mode: "reconciler",
    rate: 5,
    count: 150,
    "dead-ms": 0,
    "window-ms": 0,
    seed: 42,
    handshake: "/tmp/gw-plant/handshake.json",
    "eg-handshake": "/tmp/eg-serve/handshake.json",
    "xds-address": "",
    out: "results",
    "timeout-ms": 30000,
    // Bootstrap, as the controller was started: "manual" (default) runs
    // the preload with the loop open and lets the controller close it on
    // quiet; "auto" runs the loop closed from the first write.
    // switch-quiet-ms is the controller's switch period.
    bootstrap: "manual",
    "switch-quiet-ms": 15000,
  },
});
const cfg = {
  trace: argv.trace,
  regions: Number(argv.regions),
  system: argv.system,
  rate: Number(argv.rate),
  count: Number(argv.count),
  deadMs: Number(argv["dead-ms"]),
  windowMs: Number(argv["window-ms"]),
  seed: Number(argv.seed),
  out: argv.out,
  timeoutMs: Number(argv["timeout-ms"]),
};
const mode = (cfg.system === "dgw" ? argv.mode : cfg.system) + (argv.variant ? `-${argv.variant}` : "");
const rng = mulberry32(cfg.seed);

const world = traces.generate(cfg.trace, cfg.regions, cfg.seed);
const routeKind = world.routes[0].kind;
const homeNs = world.namespaces[0].metadata.name;

const stack = new K8sStack({
  system: cfg.system,
  handshake: argv.handshake,
  egHandshake: argv["eg-handshake"],
  xdsAddress: argv["xds-address"],
  watchGateways: [[homeNs, "gw-1"]],
  tamper: true,
});

// --- Preload and oracle capture (the disturbance benchmark's contract). ---
await stack.ensureNamespaces(world.namespaces, cfg.timeoutMs * 10);
stack.write("GatewayClass", world.gatewayClasses);
stack.write("Gateway", world.gateways);
stack.write("Service", world.services);
stack.write("EndpointSlice", world.slices);
stack.write(routeKind, world.routes);
// The preload has converged when every Gateway and Service has reached the
// xDS client. A contender other than delta-gateway scopes its xDS by proxy,
// so the single watching client never sees the whole world: there the
// accepted route statuses mark convergence.
if (cfg.system !== "dgw") {
  await stack.waitUntil(
    () => stack.acceptedRoutes("") >= world.routes.length,
    cfg.timeoutMs * 10,
    "preload status convergence",
  );
} else {
  await stack.waitUntil(
    () => stack.taps.lds.events >= world.gateways.length && stack.taps.eds.events >= world.services.length,
    cfg.timeoutMs * 10,
    "preload xDS convergence",
  );
}
await stack.settle(1500, cfg.timeoutMs * 10);
// A manual bootstrap: the controller (started with --bootstrap manual)
// ran the preload with the loop open and closes it by itself once its
// inputs have been quiet for its switch period; wait out twice that
// period of quiet, so that the switch and whatever it found to correct
// are behind us before measuring.
if (cfg.system === "dgw" && argv.bootstrap !== "auto" && ["reconciler", "smith"].includes(argv.mode)) {
  const t0 = performance.now();
  await stack.settle(2 * Number(argv["switch-quiet-ms"]), cfg.timeoutMs * 10);
  console.log(`bootstrap: loop closed by the controller, quiet after ${(performance.now() - t0).toFixed(0)}ms`);
}

const oracle = new Map();
for (const [key, doc] of stack.latest) {
  if (doc.status && TAMPER_KINDS.some((k) => key.startsWith(`${k}/`))) {
    oracle.set(key, dgw.normalizeStatus(doc.status));
  }
}
if (oracle.size < world.gateways.length + world.routes.length) {
  throw new Error(`oracle too small: ${oracle.size} statused objects`);
}
console.log(`converged: oracle=${oracle.size} statused objects`);

// --- The status trace: every watched status event of a tamper target,
// with its arrival time and whether it matches the oracle. ---
const trace = new Map();
for (const tap of [stack.taps.gateway, stack.taps.route]) {
  subscribe(tap.topic, (entries) => {
    const at = performance.now();
    for (const [doc, w] of entries) {
      const key = dgw.objKey(doc);
      if (w > 0 && oracle.has(key)) {
        if (!trace.has(key)) {
          trace.set(key, []);
        }
        trace.get(key).push({ at, ok: dgw.normalizeStatus(doc.status) === oracle.get(key) });
      }
    }
  });
}

function tamper(key) {
  const cur = stack.latest.get(key);
  const doc = {
    kind: cur.kind,
    metadata: { name: cur.metadata.name, namespace: cur.metadata.namespace },
    status:
      cur.kind === "Gateway"
        ? {
            conditions: [{
              type: "Accepted",
              status: "False",
              reason: "Tampered",
              message: "bench tamper",
              // The CRD requires a transition time on every condition; the
              // value is process noise (drift comparison strips it).
              lastTransitionTime: new Date().toISOString(),
            }],
          }
        : { parents: [] },
  };
  stack.tamperStatus(cur.kind, doc);
}

// healOf returns how long the status of key stayed wrong after the write
// at t: from the first tampered event to the first matching one after it.
// Undefined while the status has not been restored.
function healOf(key, t, until) {
  const evs = (trace.get(key) || []).filter((e) => e.at >= t && e.at < until);
  const bad = evs.findIndex((e) => !e.ok);
  if (bad < 0) {
    return undefined;
  }
  const good = evs.slice(bad + 1).find((e) => e.ok);
  return good ? good.at - evs[bad].at : undefined;
}

const targets = [...oracle.keys()];
for (let i = targets.length - 1; i > 0; i--) {
  const j = Math.floor(rng() * (i + 1));
  [targets[i], targets[j]] = [targets[j], targets[i]];
}
const sleepMs = (ms) => new Promise((r) => setTimeout(r, Math.max(0, ms)));

// --- The disturbances: one status overwrite every 1/rate seconds on an
// absolute schedule, cycling through the shuffled targets so that no
// object is hit again before its previous correction has long settled. ---
const period = 1000 / cfg.rate;
const t0 = new Date().toISOString();
const start = performance.now();
const hits = [];
for (let i = 0; i < cfg.count; i++) {
  const key = targets[i % targets.length];
  hits.push({ key, at: performance.now() });
  tamper(key);
  await sleepMs(start + (i + 1) * period - performance.now());
}
const nextHit = (i) => {
  const j = i + targets.length;
  return j < hits.length ? hits[j].at : Infinity;
};

// Wait until every status is restored, then leave time for the writes the
// controller still has under way to reach the request log.
const deadline = performance.now() + Math.max(60000, 20 * cfg.deadMs);
for (;;) {
  if (hits.every((h, i) => healOf(h.key, h.at, nextHit(i)) !== undefined) || performance.now() > deadline) {
    break;
  }
  await sleepMs(50);
}
await sleepMs(3000 + 2 * cfg.deadMs + cfg.windowMs);
const t2 = new Date().toISOString();

if (!fs.existsSync(cfg.out)) {
  fs.mkdirSync(cfg.out);
}
const heals = [];
hits.forEach((h, i) => {
  const ms = healOf(h.key, h.at, nextHit(i));
  if (ms !== undefined) {
    heals.push(ms);
  }
  csvAppend(
    `${cfg.out}/E5-deadtime-heal-${mode}-d${cfg.deadMs}.csv`,
    ["i", "key", "heal_ms"],
    [i, h.key, ms === undefined ? -1 : ms.toFixed(1)],
  );
});
heals.sort((a, b) => a - b);
const q = (p) => (heals.length ? heals[Math.min(heals.length - 1, Math.floor(p * heals.length))].toFixed(1) : "");
csvAppend(
  `${cfg.out}/E5-deadtime-points.csv`,
  ["mode", "dead_ms", "window_ms", "rate", "count", "healed", "median_ms", "p95_ms", "max_ms", "t0", "t2", "runtime_errors"],
  [mode, cfg.deadMs, cfg.windowMs, cfg.rate, cfg.count, heals.length, q(0.5), q(0.95), q(1), t0, t2, stack.runtimeErrors],
);
console.log(
  `E5 deadtime mode=${mode} dead=${cfg.deadMs}ms: healed=${heals.length}/${cfg.count} ` +
    `median=${q(0.5)}ms p95=${q(0.95)}ms max=${q(1)}ms runtime_errors=${stack.runtimeErrors}`,
);
console.log(`STATS ${JSON.stringify(runtime.stats())}`);
exit(0);
