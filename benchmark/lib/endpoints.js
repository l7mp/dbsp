// The endpoints controller under measurement, compiled in one of four
// architectural modes. All modes share the same declarative program; they
// differ only in the transforms applied, which is the point: the benchmark
// compares architectures, not implementations.
//
//   sotw:        Model 1: snapshot adapters on the inputs only (a
//                commit boundary configuration), so the output ships
//                the recomputed full state - the level - every step.
//   sotw-diff:   Model 2: the plain commit (full snapshot adapters);
//                the same recomputed state leaves through the output
//                differentiator as a delta. Same compute, opposite
//                shipping.
//   incremental: automatically incrementalized circuit (Model 3). Both
//                compute and update are delta-sized, but the loop is open.
//   sotw-reconciled: the desired-state Reconciler alone, evaluated on
//                snapshots (the plain commit): every step recomputes the
//                full desired state and emits its difference from the full
//                observed state, U = D - Y. The snapshot form of the next
//                mode, as sotw-diff is the snapshot form of incremental.
//   reconciled:  incremental + desired-state Reconciler. The
//                output emits the outstanding correction U = I(dD - dY);
//                the "observed" input carries the plant feedback.
//   go, go-watch, go-typed, go-typed-watch: no circuit. The native Go
//                controller of benchmark/gocontroller runs on the same
//                topics, attached to the runtime bus by the dbsp-go
//                binary. The watch variants also run a pass on every
//                event of the observed topic; the typed variants decode
//                the documents into Go structs on ingest.
//
// The optional indexed flag switches @join from the generic cartesian
// product (predicate evaluated on every pair) to the indexed equi-join.

const OBSERVED = "observed";
const OUTPUT = "endpoints";

const JOIN_PRED = {
  "@eq": ["$.pods.metadata.labels.app", "$.services.spec.selector.app"],
};
const JOIN_INDEX = {
  index: { pods: "$.metadata.labels.app", services: "$.spec.selector.app" },
};

// stages returns the per-case pipeline stages (shared by all modes).
function stages(kase, indexed) {
  const join = { "@join": indexed ? [JOIN_PRED, JOIN_INDEX] : [JOIN_PRED] };
  switch (kase) {
    case "join":
      return [
        join,
        {
          "@project": {
            kind: "Endpoint",
            svc: "$.services.metadata.name",
            pod: "$.pods.metadata.name",
            ip: "$.pods.status.podIP",
          },
        },
      ];
    case "pair":
    case "ratio":
    case "fanout":
      return [
        join,
        { "@groupBy": ["$.services.metadata.name", "$.pods.status.podIP"] },
        {
          "@project": {
            kind: "Endpoints",
            metadata: { name: "$.key" },
            endpoints: "$.values",
          },
        },
      ];
    default:
      throw new Error(`unknown case: ${kase}`);
  }
}

// compile builds and validates the circuit for (kase, mode). Returns
// { circuit, output, observed } where observed names the plant-feedback
// topic when the circuit has one and is null otherwise: the closed modes
// read the observed topic.
function compile(opts) {
  const kase = opts.case;
  const mode = opts.mode;
  const indexed = !!opts.indexed;

  if (mode.startsWith("go")) {
    return { circuit: null, output: OUTPUT, observed: OBSERVED };
  }

  const inputs = ["pods", "services"];
  const observed = mode === "sotw-reconciled" || mode === "reconciled";
  if (observed) {
    inputs.push(OBSERVED);
  }

  const program = [
    [{ "@inputs": ["pods", "services"] }, ...stages(kase, indexed), { "@output": OUTPUT }],
  ];
  let c = aggregate.compile(program, {
    inputs: inputs,
    outputs: [{ name: OUTPUT, logical: OUTPUT }],
    name: `endpoints-${kase}-${mode}`,
  });

  switch (mode) {
    case "sotw":
    case "sotw-diff":
      // No transforms: the commit boundary configuration below decides
      // whether the output ships the level (sotw) or its delta.
      break;
    case "sotw-reconciled":
      c.transform([{ name: "Reconciler", pairs: [[OBSERVED, OUTPUT]] }]);
      break;
    case "incremental":
      c.transform([{ name: "Incrementalizer" }]);
      break;
    case "reconciled":
      c.transform([{ name: "Incrementalizer" }, { name: "Reconciler", pairs: [[OBSERVED, OUTPUT]] }]);
      break;
    default:
      throw new Error(`unknown mode: ${mode}`);
  }
  if (mode === "sotw") {
    // Model 1: adapt the inputs, ship the raw recomputed level.
    c.commit({ inputs: inputs, outputs: [] });
  } else {
    c.commit();
  }
  return { circuit: c, output: OUTPUT, observed: observed ? OBSERVED : null };
}

// CLOSED lists the modes that write the correction U against the observed
// state; their plant applies it idempotently and reports its own changes.
const CLOSED = ["sotw-reconciled", "reconciled", "go", "go-watch", "go-typed", "go-typed-watch"];

module.exports = { compile, OUTPUT, OBSERVED, CLOSED };
