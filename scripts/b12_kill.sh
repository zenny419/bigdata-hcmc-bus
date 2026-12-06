#!/usr/bin/env bash
set -u
[ $# -ge 5 ] || { echo "USAGE: b12_kill.sh ENGINE POLICY RUN QUERY KILL_AT [CATALOG] [SCHEMA]"; exit 2; }
ENGINE=$1; POLICY=$2; RUN=$3; Q=$4; KILL_AT=$5; CAT=${6:-iceberg}; SCH=${7:-tpch_sf10}
cd ~/bigdata-stack || exit 2
CSV=${B12_CSV:-logs/b12_runs.csv}
SQL=scripts/sql/$Q.sql
case $ENGINE in
  trino) COORD=trino; WORKER=trino-worker-1; CLI=trino ;;
  presto) COORD=presto; WORKER=presto-worker-1; CLI=presto-cli ;;
  *) echo "BAD ENGINE $ENGINE"; exit 2 ;;
esac
mkdir -p logs/b12
OUT=logs/b12/$RUN
sq() { docker exec $COORD $CLI --execute "$1" 2>&1 | tr -d '"'; }
d() { awk -v a="$1" -v b="$2" 'BEGIN{printf "%.1f", a-b}'; }
nodes() { sq "SELECT count(*) FROM system.runtime.nodes WHERE state = 'active'"; }
health() { docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' $WORKER; }
test -s "$SQL" || { echo "NO SQL $SQL"; exit 2; }
grep -q "^[^,]*,[^,]*,[^,]*,$RUN," "$CSV" 2>/dev/null && { echo "RUN EXISTS $RUN"; exit 2; }
n=$(nodes); [ "$n" = "3" ] || { echo "NODES $n"; exit 2; }
b=$(sq "SELECT count(*) FROM system.runtime.queries WHERE state NOT IN ('FINISHED', 'FAILED') AND query NOT LIKE '%system.runtime%'")
[ "$b" = "0" ] || { echo "BUSY $b"; exit 2; }
test -s "$CSV" || echo "ts,engine,policy,run,query,catalog,schema,kill_at,killed,rc,state,error_code,wall_s,after_kill_s,recover_s,rows,md5,query_id" > "$CSV"
echo "START $RUN $ENGINE $POLICY $Q $CAT.$SCH kill_at=$KILL_AT $(date -u +%H:%M:%S)"
s=$(date +%s.%N)
docker exec $COORD $CLI --catalog $CAT --schema $SCH --source b12_$RUN --execute "$(cat $SQL)" > $OUT.out 2> $OUT.err &
pid=$!
killed=0; k=""
if [ "$KILL_AT" != "0" ]; then
  sleep "$KILL_AT"
  if kill -0 $pid 2>/dev/null; then
    docker kill $WORKER > /dev/null
    k=$(date +%s.%N); killed=1
    echo "KILLED $WORKER at $(d $k $s) s"
  else
    echo "FINISHED BEFORE KILL"
  fi
fi
wait $pid; rc=$?
e=$(date +%s.%N)
echo "END rc=$rc at $(d $e $s) s"
rec=""
if [ $killed = 1 ]; then
  docker start $WORKER > /dev/null
  r0=$(date +%s.%N)
  sleep 10
  for i in $(seq 1 60); do
    h=$(health)
    { [ "$h" = "healthy" ] || [ "$h" = "none" ]; } && [ "$(nodes)" = "3" ] && break
    sleep 3
  done
  rec=$(d $(date +%s.%N) $r0)
  echo "RECOVER health=$(health) nodes=$(nodes) after $rec s"
fi
ECOL="coalesce(CAST(error_code AS varchar), '')"; [ "$CLI" = presto-cli ] && ECOL="''"
info=$(sq "SELECT query_id, state, $ECOL FROM system.runtime.queries WHERE source = 'b12_$RUN' ORDER BY created DESC LIMIT 1")
qid=$(echo "$info" | cut -d, -f1); st=$(echo "$info" | cut -d, -f2); ec=$(echo "$info" | cut -d, -f3)
rows=$(wc -l < $OUT.out); md5=$(md5sum < $OUT.out | cut -c1-12)
ak=""; [ $killed = 1 ] && ak=$(d $e $k)
echo "$(date -u +%FT%T),$ENGINE,$POLICY,$RUN,$Q,$CAT,$SCH,$KILL_AT,$killed,$rc,$st,$ec,$(d $e $s),$ak,$rec,$rows,$md5,$qid" >> "$CSV"
echo "RESULT run=$RUN state=$st error_code=$ec rc=$rc wall_s=$(d $e $s) after_kill_s=$ak recover_s=$rec rows=$rows md5=$md5"
[ $rc = 0 ] || head -n 3 $OUT.err | cut -c1-200
