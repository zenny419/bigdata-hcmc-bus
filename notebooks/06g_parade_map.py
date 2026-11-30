import sys
import h3
import folium
from pyspark.sql import SparkSession, functions as F

ROUTE = sys.argv[1]
DAY = sys.argv[2]
H1 = int(sys.argv[3])
H2 = int(sys.argv[4])
MAPPING = "/home/iceberg/bus-data/ref/vehicle_route_mapping.csv"
OUT = f"/home/iceberg/notebooks/bus/out_parade_map_{ROUTE}_{DAY}_{H1:02d}-{H2:02d}h.html"

spark = SparkSession.builder.appName("06g_parade_map").getOrCreate()

single = (spark.read.option("header", True).csv(MAPPING)
          .groupBy("vehicle")
          .agg(F.countDistinct("route_id").alias("n"), F.min("route_id").alias("route_id"))
          .where((F.col("n") == 1) & (F.col("route_id") == ROUTE))
          .select("vehicle"))

core_rows = spark.table("demo.bus.route_core_cells").where(F.col("route_id") == ROUTE).collect()
core = {r.cell: r.share for r in core_rows}

seen_rows = (spark.table("demo.bus.gps_silver")
             .where((F.col("event_date") == F.to_date(F.lit(DAY))) & (F.col("is_stationary") == False))
             .where(F.hour("ts").between(H1, H2))
             .join(F.broadcast(single), "vehicle")
             .groupBy(F.col("h3_r9").alias("cell"))
             .agg(F.countDistinct("vehicle").alias("n_veh"))
             .collect())
seen = {r.cell: r.n_veh for r in seen_rows}

boundary = h3.cell_to_boundary if hasattr(h3, "cell_to_boundary") else h3.h3_to_geo_boundary
center = h3.cell_to_latlng if hasattr(h3, "cell_to_latlng") else h3.h3_to_geo

pts = [center(c) for c in core]
m = folium.Map(location=[sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts)],
               zoom_start=13, tiles=None)
ESRI = "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas"
folium.TileLayer(ESRI + "/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}", attr="Tiles © Esri", name="Esri light grey").add_to(m)
folium.TileLayer(ESRI + "/World_Light_Gray_Reference/MapServer/tile/{z}/{y}/{x}", attr="Tiles © Esri", name="Street names", overlay=True).add_to(m)
folium.TileLayer("OpenStreetMap", name="OpenStreetMap", show=False).add_to(m)


def draw(cell, color, opacity, tip):
    folium.Polygon([list(p) for p in boundary(cell)], color=color, weight=1, fill=True,
                   fill_color=color, fill_opacity=opacity, tooltip=tip).add_to(m)


n_on = n_skip = n_off = 0
for c, share in core.items():
    if c in seen:
        n_on += 1
        draw(c, "#2b6cb0", 0.45, f"corridor, {seen[c]} vehicles")
    else:
        n_skip += 1
        draw(c, "#888888", 0.35, f"corridor, not visited (baseline share {share:.2f})")
for c, n in seen.items():
    if c not in core:
        n_off += 1
        draw(c, "#e53e3e", 0.65, f"off corridor, {n} vehicles")

title = (f"Route {ROUTE}, {DAY} {H1:02d}:00-{H2:02d}:59 | blue: corridor cells in use ({n_on}) | "
         f"grey: corridor cells skipped ({n_skip}) | red: cells off the corridor ({n_off})")
m.get_root().html.add_child(folium.Element(
    f'<div style="position:fixed;top:10px;left:60px;z-index:9999;background:#fff;padding:6px 10px;'
    f'border:1px solid #999;font:13px sans-serif">{title}</div>'))
folium.LayerControl().add_to(m)
m.save(OUT)

print(f"RESULT route={ROUTE} day={DAY} hours={H1}-{H2} n_core={len(core)} n_in_use={n_on} n_skipped={n_skip} n_off={n_off} out={OUT}")
print("ALL OK" if len(core) > 0 and len(seen) > 0 else "CHECK FAILED")
spark.stop()
