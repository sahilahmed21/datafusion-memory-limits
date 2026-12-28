#!/bin/bash
# Reservation-before-allocation at its strictest: refuse any allocation above N MB.
export DFMEM_SPILL=/dev/shm/dfmem-spill
for c in "stragg 16 40" "stragg 16 70" "stragg 16 130" "join 100 100" "join 100 1200" "sort 100 100" "sort 100 200"; do
  set -- $c
  extra=""; [ "$1" = sort ] && extra="partitions=1"
  out=$(DFMEM_HARD_MB=$3 "$HOME/dfmem/dfmem" run "$HOME/dfmem/data/uniform" $1 $2 $extra 2>/tmp/hard.err); rc=$?
  echo "$1 pool=$2 hard=${3}MB $extra exit=$rc $(echo "$out" | grep -o '"status":"[a-z]*"') $(grep -m1 -i 'memory allocation\|panicked' /tmp/hard.err | cut -c1-120)"
done
