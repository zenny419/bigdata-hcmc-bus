#!/usr/bin/env bash
ENGINE=$1
POLICY=$2
TAG=$3
export B12_CSV=logs/b16_runs.csv
for q in q18 q01; do
  for r in w b1 b2 b3; do
    scripts/b12_kill.sh "$ENGINE" "$POLICY" "b16_${TAG}_${q}_${r}" "$q" 0 || exit 1
  done
done
echo B16_DONE "$TAG"
