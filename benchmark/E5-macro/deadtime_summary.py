#!/usr/bin/env python3
"""Join the dead-time driver's points with the apiserver request logs.

For every row of <dir>/E5-deadtime-points.csv, count in the point's request
log the status-subresource writes inside [t0, t2], split by author: the
driver (user agent "bench-driver", the disturbances themselves) versus the
controller under test. per_fix = controller writes / disturbances: 1.0 is
exactly-once actuation. Emits <dir>/E5-deadtime.csv.
"""

import csv
import json
import os
import sys


def count_writes(log_path, t0, t2):
    sut = driver = 0
    with open(log_path) as f:
        for line in f:
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if ev.get("verb") not in ("patch", "update"):
                continue
            if "/status" not in ev.get("requestURI", ""):
                continue
            if not (t0 <= ev.get("requestReceivedTimestamp", "") <= t2):
                continue
            if ev.get("userAgent", "").startswith("bench-driver"):
                driver += 1
            else:
                sut += 1
    return sut, driver


def main(d):
    rows = []
    with open(os.path.join(d, "E5-deadtime-points.csv")) as f:
        for row in csv.DictReader(f):
            mode = row["mode"]
            label = "smith-" + mode.split("-")[1] if mode.startswith("smith") else mode
            log = os.path.join(d, f"requests-dt-{label}-d{row['dead_ms']}.log")
            try:
                sut, driver = count_writes(log, row["t0"], row["t2"])
            except OSError:
                continue
            row = dict(row, sut_writes=sut, driver_writes=driver, per_fix=f"{sut / int(row['count']):.2f}")
            del row["t0"], row["t2"]
            rows.append(row)
    if not rows:
        return
    with open(os.path.join(d, "E5-deadtime.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    for r in rows:
        print(
            f"deadtime mode={r['mode']} dead={r['dead_ms']}ms: healed={r['healed']}/{r['count']} "
            f"median={r['median_ms']}ms writes={r['sut_writes']} (x{r['per_fix']} per fix)"
        )


if __name__ == "__main__":
    main(sys.argv[1])
