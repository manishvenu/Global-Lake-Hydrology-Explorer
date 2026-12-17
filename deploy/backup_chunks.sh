#!/usr/bin/env bash
# Chunked, restartable backup of the GLHE server data (LocalData, lake tiles, lake outputs).
#
# Usage: deploy/backup_chunks.sh local|remote DEST
#   local  : run ON the server; copies from $HOME into DEST
#   remote : run on another machine; pulls from $GLHE_BACKUP_HOST (default general@cnc-wsl) over ssh
#
# Every chunk is one short rsync: one time-slab of one Zarr variable, a Zarr's metadata, or one
# small item. A finished chunk gets a marker in DEST/.backup-done and is skipped next time, so the
# script can be killed (or the network / machine can drop) at any point and simply rerun.
# Progress goes to DEST/.backup.log; stdout gets one line per pass and "ALL DONE" at the end.
set -u
MODE=${1:?local|remote}
DEST=${2:?destination directory}
HOST=${GLHE_BACKUP_HOST:-general@cnc-wsl}
MAX_PASSES=${GLHE_BACKUP_MAX_PASSES:-1000}
SSH="ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=4"

mkdir -p "$DEST/.backup-done"
LOG="$DEST/.backup.log"
CHUNKS="$DEST/.backup-chunks.txt"

# Chunk list, built on the server: "source dir (rel. to server home)|dest dir (rel. to DEST)|pattern"
# pattern: "*" = whole dir, ".z*" = Zarr metadata files, anything else = one name / Zarr chunk prefix
LIST_CMD='cd ~ || exit 1
echo "glhe-data/LakeOutputDirectory/|LakeOutputDirectory/|*"
echo "glhe-tiles/|glhe-tiles/|*"
for f in glhe-data/LocalData/*; do [ -f "$f" ] && echo "glhe-data/LocalData/|LocalData/|$(basename "$f")"; done
for z in glhe-data/LocalData/zarr/*.zarr; do
  zn=$(basename "$z")
  echo "$z/|LocalData/zarr/$zn/|.z*"
  for v in "$z"/*/; do
    v=${v%/}; vn=$(basename "$v")
    echo "$v/|LocalData/zarr/$zn/$vn/|.z*"
    ls "$v" | grep -v "^\." | cut -d. -f1 | sort -un | while read -r t; do
      echo "$v/|LocalData/zarr/$zn/$vn/|$t"
    done
  done
done'

if [ ! -s "$CHUNKS" ]; then
  if [ "$MODE" = remote ]; then
    $SSH "$HOST" "$LIST_CMD" > "$CHUNKS.tmp" < /dev/null
  else
    bash -c "$LIST_CMD" > "$CHUNKS.tmp" < /dev/null
  fi || { echo "could not list chunks"; rm -f "$CHUNKS.tmp"; exit 1; }
  mv "$CHUNKS.tmp" "$CHUNKS"
fi
total=$(wc -l < "$CHUNKS" | tr -d ' ')

pass=0
while [ "$pass" -lt "$MAX_PASSES" ]; do
  pass=$((pass + 1)); left=0; failed=0
  while IFS='|' read -r s d p; do
    id=$(printf '%s|%s' "$d" "$p" | tr '/|*' '__+')
    [ -e "$DEST/.backup-done/$id" ] && continue
    left=$((left + 1))
    mkdir -p "$DEST/$d"
    case "$p" in
      "*")  F=() ;;
      ".z*") F=(--include='.z*' --exclude='*') ;;
      *)    F=(--include="$p" --include="$p.*" --include="$p/***" --exclude='*') ;;
    esac
    if [ "$MODE" = remote ]; then
      rsync -a --partial --timeout=60 -e "$SSH" ${F[@]+"${F[@]}"} "$HOST:$s" "$DEST/$d" < /dev/null
    else
      nice -n 19 rsync -a --partial --timeout=60 ${F[@]+"${F[@]}"} "$HOME/$s" "$DEST/$d" < /dev/null
    fi
    rc=$?
    if [ "$rc" -eq 0 ]; then
      touch "$DEST/.backup-done/$id"
      n=$(ls "$DEST/.backup-done" | wc -l | tr -d ' ')
      echo "$(date '+%F %T') ok   [$n/$total] $d $p" >> "$LOG"
    else
      failed=$((failed + 1))
      echo "$(date '+%F %T') FAIL rc=$rc $d $p" >> "$LOG"
      sleep 20
    fi
  done < "$CHUNKS"
  n=$(ls "$DEST/.backup-done" | wc -l | tr -d ' ')
  echo "$(date '+%F %T') pass $pass: $n/$total chunks done, $failed failed this pass"
  if [ "$left" -eq 0 ] || [ "$n" -ge "$total" ]; then
    echo "$(date '+%F %T') ALL DONE ($total chunks) -> $DEST"
    exit 0
  fi
  sleep 60
done
echo "stopped after $MAX_PASSES passes; rerun to continue"
exit 1
