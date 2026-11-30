import csv
import datetime
import pathlib
import sys

ROOT = pathlib.Path.home() / "bigdata-stack"
RUNS = ROOT / "notebooks" / "runs.csv"
CONFIGS = [(8, 16), (16, 8), (64, 2), (32, 4)]
STEPS = ["06c_banding", "06d_score"]
SKIP = {"b", "r", "seconds", "n", "t", "j_min"}
SUFFIX = "local[4] driver12g broadcast"
MACHINE = "E4as_v4"


def parse(path):
    text = path.read_text()
    if "ALL OK" not in text:
        return None
    out = []
    for line in text.splitlines():
        if line.startswith("RESULT"):
            parts = line.split()
            kv = dict(p.split("=", 1) for p in parts[1:] if "=" in p)
            out.append((parts[0], kv))
    return out


def rows_for(step, b, r, run_id):
    path = ROOT / "logs" / f"b10_5b_{step}_{b}x{r}.log"
    if not path.exists():
        print(f"SKIP missing {path.name}", file=sys.stderr)
        return []
    results = parse(path)
    if not results:
        print(f"SKIP no ALL OK in {path.name}", file=sys.stderr)
        return []
    seconds = next(kv["seconds"] for tag, kv in results if "seconds" in kv)
    n_rows = next((kv["n"] for tag, kv in results if "n" in kv), "20530")
    config = f"{step} b={b} r={r} {SUFFIX}"
    base = [run_id, "lsh", config, n_rows]
    rows = [base + ["seconds", seconds, seconds, MACHINE]]
    for tag, kv in results:
        tail = f"_t{kv['t']}" if "t" in kv else ""
        for k, v in kv.items():
            if k not in SKIP:
                rows.append(base + [k + tail, v, seconds, MACHINE])
    return rows


def main():
    run_id = "lsh_" + datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d_%H%M")
    rows = [row for b, r in CONFIGS for step in STEPS for row in rows_for(step, b, r, run_id)]
    if "--write" not in sys.argv:
        csv.writer(sys.stdout).writerows(rows)
        print(f"DRY RUN rows={len(rows)}", file=sys.stderr)
        return
    with RUNS.open() as f:
        if any(row[1] == "lsh" for row in csv.reader(f)):
            sys.exit("runs.csv already has lsh rows, not writing")
    with RUNS.open("a", newline="") as f:
        csv.writer(f).writerows(rows)
    print(f"WROTE rows={len(rows)} run_id={run_id}")


main()
