#!/bin/sh
# gen-payload SIZE COUNT: COUNT distinct JSON-like lines of exactly SIZE bytes,
# for kafka-producer-perf-test --payload-file (one random line per record).
# The padding is random base64, so gzip sees realistic, not ideal, ratios.
set -eu
size=$1 n=$2
head -c $((n * size)) /dev/urandom | base64 -w "$size" | head -n "$n" | awk -v size="$size" '
{
	split("click view purchase signup logout search", ev, " ")
	s = sprintf("{\"id\":%d,\"user\":\"u%06d\",\"event\":\"%s\",\"ts\":%d,\"pad\":\"", NR, (NR * 7919) % 1000000, ev[NR % 6 + 1], 1765000000000 + NR)
	need = size - length(s) - 2
	if (need < 0) { print "size too small" > "/dev/stderr"; exit 1 }
	print s substr($0, 1, need) "\"}"
}'
