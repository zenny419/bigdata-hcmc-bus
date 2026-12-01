import glob
import json
import os
import sys
import time
from kafka import KafkaProducer

D1, H1, D2, H2 = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
SPEED = float(sys.argv[5]) if len(sys.argv) > 5 else 60.0
TOPIC = sys.argv[6] if len(sys.argv) > 6 else "bus_gps"
ROOT = "/home/iceberg/bus-data/replay"
BOOT = "kafka:19092"

dirs = []
for p in sorted(glob.glob(os.path.join(ROOT, "d=*", "h=*"))):
    d = p.split("d=")[1].split("/")[0]
    h = p.split("h=")[1]
    if (D1, H1) <= (d, h) <= (D2, H2):
        dirs.append(p)

if not dirs:
    print("CHECK FAILED no hour folders in range")
    sys.exit(1)

producer = KafkaProducer(bootstrap_servers=BOOT, linger_ms=20, batch_size=65536, acks=1)

n = 0
t_first = None
t_last = None
wall0 = None
max_lag = 0.0

for p in dirs:
    for f in sorted(glob.glob(os.path.join(p, "*.json"))):
        with open(f) as fh:
            for line in fh:
                m = json.loads(line)
                t = m["t"]
                if t_first is None:
                    t_first = t
                    wall0 = time.time()
                target = wall0 + (t - t_first) / SPEED
                now = time.time()
                if target - now > 0.005:
                    time.sleep(target - now)
                    now = time.time()
                lag = now - target
                if lag > max_lag:
                    max_lag = lag
                m["produce_ts"] = int(now * 1000)
                producer.send(TOPIC, key=m["vehicle"].encode(), value=json.dumps(m).encode())
                n += 1
                t_last = t
    print("HOUR %s sent_total=%d max_lag_s=%.2f" % (p[len(ROOT) + 1:], n, max_lag), flush=True)

producer.flush()
wall = time.time() - wall0
data_s = t_last - t_first
print("RESULT topic=%s speed=%.0f n_hours=%d n_sent=%d seconds=%.1f data_seconds=%d speed_real=%.1f msgs_per_s=%.0f max_lag_s=%.2f"
      % (TOPIC, SPEED, len(dirs), n, wall, data_s, data_s / wall, n / wall, max_lag))
ok = n > 0 and max_lag < 5
print("ALL OK" if ok else "CHECK FAILED")
sys.exit(0 if ok else 1)
