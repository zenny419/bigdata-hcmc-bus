import csv
import h3

keep = set()
for r in csv.DictReader(open("/tmp/d18_cells.csv")):
    if float(r["base_avg_veh"]) >= 0.3 or int(r["n_veh"]) > 0:
        keep.add(r["cell"])
for r in csv.DictReader(open("/tmp/closure_zone_cells_r9.csv")):
    keep.add(r["cell"])

bound = getattr(h3, "cell_to_boundary", None) or h3.h3_to_geo_boundary
center = getattr(h3, "cell_to_latlng", None) or h3.h3_to_geo

w = csv.writer(open("/tmp/d18_cell_geo.csv", "w", newline=""))
w.writerow(["cell", "lat", "lon", "boundary"])
for c in sorted(keep):
    la, lo = center(c)
    b = ";".join("%.6f %.6f" % (p[0], p[1]) for p in bound(c))
    w.writerow([c, "%.6f" % la, "%.6f" % lo, b])
print("CELLS", len(keep), "H3", getattr(h3, "__version__", "?"))
