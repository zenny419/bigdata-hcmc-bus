import csv
import json
import h3

MAIN = [(10.79049, 106.70151), (10.78449, 106.70799), (10.7825, 106.70623), (10.78282, 106.7055), (10.7792, 106.70218), (10.7768, 106.69992), (10.77582, 106.69905), (10.7728, 106.69545), (10.77121, 106.69386), (10.77427, 106.6882), (10.78187, 106.69591), (10.78221, 106.69654), (10.7829, 106.69652), (10.78538, 106.69854), (10.78645, 106.69767)]
STRIP = [(10.78291, 106.70655), (10.7802, 106.70909), (10.77773, 106.71378), (10.77697, 106.71323), (10.77958, 106.70882), (10.78243, 106.70599)]
OUT = "/home/iceberg/bus-data/vung_cam_h3_r9.csv"
GEO = "/home/iceberg/bus-data/polygon_vung_cam.geojson"
RES = 9

rows, seen = [], set()
for part, poly in [("main", MAIN), ("strip", STRIP)]:
    shape = h3.LatLngPoly(poly)
    center = set(h3.h3shape_to_cells(shape, RES))
    overlap = set(h3.h3shape_to_cells_experimental(shape, RES, contain="overlap"))
    for cell in sorted(center | overlap):
        if cell not in seen:
            seen.add(cell)
            rows.append((cell, part, 0 if cell in center else 1))
    print(f"PART {part} n_center={len(center)} n_overlap={len(overlap)} missing_center_in_overlap={len(center - overlap)}")

with open(OUT, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["cell", "part", "edge"])
    w.writerows(rows)

feats = [{"type": "Feature", "properties": {"name": n}, "geometry": {"type": "Polygon", "coordinates": [[[lo, la] for la, lo in p + p[:1]]]}} for n, p in [("parade_zone_main", MAIN), ("ba_son_bridge_strip", STRIP)]]
json.dump({"type": "FeatureCollection", "features": feats}, open(GEO, "w"))

n_core = sum(1 for r in rows if r[2] == 0)
bad = sum(1 for r in rows if h3.get_resolution(r[0]) != RES)
print(f"RESULT h3={h3.__version__} n_cells={len(rows)} n_core={n_core} n_edge={len(rows) - n_core} bad_res={bad}")
print("ALL OK" if rows and bad == 0 and n_core > 0 else "CHECK FAILED")