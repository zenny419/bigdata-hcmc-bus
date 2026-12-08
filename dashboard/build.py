import csv
import json
import math
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
DATA = HERE / "data"
OUT = HERE / "dashboard.html"

RUN_FACTS = {
    "run_id": "m8c",
    "msgs_per_s": 414,
    "max_lag_s": 0.22,
    "n_sent": 99222,
    "latency_min": 31.9,
    "emit_after_window_min": 21.9,
    "windows_total": 44,
    "hll_err": 0.0197,
    "trigger_s": 5,
    "window_min": 10,
    "slide_min": 5,
    "watermark_min": 15,
    "alert_ratio": 0.25,
    "baseline": "30 days, 21 Mar - 20 Apr 2025, excl. 7 Apr",
}

CLOSURE = {
    "name": "Reunification Day parade, 30 Apr 2025",
    "source": "PC08 traffic police notice",
    "start_min": 180,
    "end_min": 720,
}

GROUP_A = ["93", "88", "72", "01", "91"]
GROUP_B = ["152", "30"]

EVENT_LABEL = {
    "p1_0418": "18 Apr rehearsal 1",
    "p2_0422": "22 Apr rehearsal 2",
    "sd_0425": "25 Apr sector drill",
    "td_0427": "27 Apr dress rehearsal",
    "x3d_0429": "29 Apr evening rehearsal",
    "main_0430": "30 Apr parade",
    "ctl_0411": "11 Apr control day",
    "ctl_0406": "6 Apr control day",
}


def hm(s):
    t = s.strip().split(" ")[-1]
    h, m = t.split(":")
    return int(h) * 60 + int(m)


def num(s):
    s = (s or "").strip()
    return float(s) if s else None


def load_stream():
    rows = []
    with open(DATA / "d18_stream_m8c.csv", newline="") as f:
        for r in csv.DictReader(f):
            rows.append({
                "s": hm(r["w_start"]),
                "e": hm(r["w_end"]),
                "veh": int(r["n_veh_exact"]),
                "approx": int(r["n_veh_approx"]),
                "msgs": int(r["n_msgs"]),
                "alert": int(r["signal_alert"]),
                "ratio": num(r["ratio"]),
                "base": num(r["baseline"]),
            })
    rows.sort(key=lambda x: x["s"])
    return rows


def load_geo():
    geo = {}
    with open(DATA / "d18_cell_geo.csv", newline="") as f:
        for r in csv.DictReader(f):
            pts = []
            for p in r["boundary"].split(";"):
                la, lo = p.split()
                pts.append((float(la), float(lo)))
            geo[r["cell"]] = (float(r["lat"]), float(r["lon"]), pts)
    return geo


def load_zone():
    zone = {}
    with open(DATA / "closure_zone_cells_r9.csv", newline="") as f:
        for r in csv.DictReader(f):
            zone[r["cell"]] = {"part": r["part"], "edge": int(r["edge"])}
    with open(DATA / "closure_zone.geojson") as f:
        gj = json.load(f)
    polys = []
    for ft in gj["features"]:
        ring = ft["geometry"]["coordinates"][0]
        polys.append({"name": ft["properties"]["name"], "ring": [(lat, lon) for lon, lat in ring]})
    return zone, polys


def load_cells():
    by = defaultdict(dict)
    slots = set()
    with open(DATA / "d18_cells.csv", newline="") as f:
        for r in csv.DictReader(f):
            s = int(r["slot_min"])
            slots.add(s)
            by[r["cell"]][s] = (int(r["n_veh"]), int(r["n_mov"]), float(r["base_avg_veh"]), float(r["base_avg_mov"]))
    return by, sorted(slots)


def projector(geo):
    lats = [v[0] for v in geo.values()]
    lons = [v[1] for v in geo.values()]
    lat0 = (min(lats) + max(lats)) / 2
    kx = math.cos(math.radians(lat0))
    minx, maxx = min(lons) * kx, max(lons) * kx
    miny, maxy = min(lats), max(lats)
    scale = 1000 / (maxx - minx)

    def p(lat, lon):
        return (round((lon * kx - minx) * scale, 1), round((maxy - lat) * scale, 1))

    return p, (0, 0, 1000, round((maxy - miny) * scale, 1))


def path(pts, p):
    xy = [p(la, lo) for la, lo in pts]
    return "M" + "L".join(f"{x} {y}" for x, y in xy) + "Z"


def build_map(geo, zone, polys, cells, slots):
    p, vb = projector(geo)
    out = []
    for c, (lat, lon, pts) in geo.items():
        d = cells.get(c, {})
        veh = [d.get(s, (0, 0, 0, 0))[0] for s in slots]
        base = [round(d.get(s, (0, 0, 0, 0))[2] * 10) for s in slots]
        item = {"d": path(pts, p), "v": veh, "b": base}
        if c in zone:
            item["z"] = 1 if zone[c]["edge"] == 0 else 2
            item["m"] = [d.get(s, (0, 0, 0, 0))[1] for s in slots]
            item["bm"] = [round(d.get(s, (0, 0, 0, 0))[3] * 10) for s in slots]
        out.append(item)
    city_v = [sum(cells[c].get(s, (0, 0, 0, 0))[0] for c in cells) for s in slots]
    city_b = [round(sum(cells[c].get(s, (0, 0, 0, 0))[2] for c in cells), 1) for s in slots]
    zp = [{"name": z["name"], "d": path(z["ring"], p)} for z in polys]
    zx = [p(la, lo) for z in polys for la, lo in z["ring"]]
    pad = 18
    zvb = [min(x for x, _ in zx) - pad, min(y for _, y in zx) - pad]
    zvb += [max(x for x, _ in zx) - zvb[0] + pad, max(y for _, y in zx) - zvb[1] + pad]
    return {
        "slots": slots,
        "cells": out,
        "zone": zp,
        "viewBox": vb,
        "zoneBox": [round(v, 1) for v in zvb],
        "cityVeh": city_v,
        "cityBase": city_b,
        "nCore": sum(1 for z in zone.values() if z["edge"] == 0),
        "nZone": len(zone),
    }


def load_routes():
    rows = []
    with open(DATA / "b17_routes.csv", newline="") as f:
        for r in csv.DictReader(f):
            rows.append({
                "variant": r["variant"],
                "event": r["event"],
                "date": r["date"],
                "slots": int(r["n_slots"]),
                "route": r["route_no"],
                "base": float(r["base_med_veh"]),
                "veh": float(r["event_veh"]),
                "ratio": num(r["ratio"]),
            })
    events = []
    for r in rows:
        if r["variant"] == "core" and r["route"] == "ALL":
            events.append({"id": r["event"], "date": r["date"], "label": EVENT_LABEL.get(r["event"], r["event"]),
                           "base": r["base"], "veh": r["veh"], "slots": r["slots"],
                           "control": r["event"].startswith("ctl")})
    events.sort(key=lambda e: e["date"])
    hist = defaultdict(list)
    for r in rows:
        if r["route"] in ("ALL",):
            continue
        hist[r["route"]].append({"event": r["event"], "date": r["date"], "variant": r["variant"],
                                 "base": r["base"], "veh": r["veh"]})
    today = [r for r in rows if r["variant"] == "core" and r["event"] == "main_0430" and r["route"] not in ("ALL",)]
    tm = []
    for r in today:
        if r["base"] <= 0:
            continue
        g = "A" if r["route"] in GROUP_A else "B" if r["route"] in GROUP_B else "MULTI" if r["route"] == "MULTI" else "Other"
        edge = next((x for x in rows if x["variant"] == "core_edge" and x["event"] == "main_0430" and x["route"] == r["route"]), None)
        tm.append({"route": r["route"], "group": g, "base": r["base"], "veh": r["veh"],
                   "edgeBase": edge["base"] if edge else None, "edgeVeh": edge["veh"] if edge else None})
    return {"events": events, "hist": hist, "today": tm}


def main():
    stream = load_stream()
    geo = load_geo()
    zone, polys = load_zone()
    cells, slots = load_cells()
    data = {
        "facts": RUN_FACTS,
        "closure": CLOSURE,
        "stream": stream,
        "map": build_map(geo, zone, polys, cells, slots),
        "routes": load_routes(),
    }
    blob = json.dumps(data, separators=(",", ":"))
    tpl = (HERE / "template.html").read_text(encoding="utf-8")
    OUT.write_text(tpl.replace("/*__DATA__*/null", blob), encoding="utf-8")
    print("WROTE", OUT.name, round(OUT.stat().st_size / 1024), "KB")
    print("STREAM", len(stream), "windows", stream[0]["s"], "-", stream[-1]["e"])
    print("CELLS", len(data["map"]["cells"]), "SLOTS", len(slots), "ZONE", data["map"]["nZone"], "CORE", data["map"]["nCore"])
    print("ROUTES today", len(data["routes"]["today"]), "EVENTS", len(data["routes"]["events"]))


if __name__ == "__main__":
    main()
