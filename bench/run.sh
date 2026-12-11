#!/usr/bin/env bash
# Consumer benchmark: kago vs franz-go, Sarama, segmentio/kafka-go,
# confluent-kafka-go (librdkafka) and the Java consumer, all against one
# Docker broker. Needs only Docker. Run from anywhere:
#
#   bench/run.sh
#   CLIENTS="kago franz" REPS=5 bench/run.sh        # a subset, more repetitions
#   KAFKA_IMAGE=apache/kafka:3.9.1 bench/run.sh     # another broker version
#   KEEP=1 bench/run.sh                             # keep the broker and its data
#   HANDLER="-handler-spin 10us" bench/run.sh        # a handler that costs CPU (Java skipped)
#   BUILD=0 IMAGE=kago-bench:exp bench/run.sh       # use an image built elsewhere
#
# A client may be given as label:client@ENV=V+ENV=V, to run a client under
# its own label with extra environment, e.g. "kago-metrics:kago@KAGO_BENCH_METRICS=1" or
# "kago-noclock:kago@KAGO_SOME_SWITCH=1".
#
# Results: bench/results/<timestamp>/summary.md (plus raw logs per run).
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(dirname "$here")"

: "${KAFKA_IMAGE:=apache/kafka:4.0.0}"       # broker
: "${JAVA_KAFKA_IMAGE:=apache/kafka:4.4.0}"  # Java client and tools
: "${CLIENTS:=kago franz sarama kafkago confluent java}"
# name:records:record-bytes:compression
: "${WORKLOADS:=plain-512:2000000:512:none small-100:5000000:100:none gzip-512:1000000:512:gzip snappy-512:1000000:512:snappy lz4-512:1000000:512:lz4 zstd-512:1000000:512:zstd}"
: "${REPS:=3}"
: "${PARTITIONS:=12}"
: "${CLIENT_CPUS:=2}"
: "${CLIENT_MEM:=2g}"
: "${BROKER_CPUS:=2}"
: "${KEEP:=0}"
: "${HANDLER:=}"                             # extra bench flags, e.g. -handler-sleep 100us
: "${IMAGE:=kago-bench:latest}"
: "${BUILD:=1}"
: "${OUT:=}"                                 # results directory (default: a new timestamped one)
export KAFKA_IMAGE BROKER_CPUS

net=kago-bench_default
img=$IMAGE
out="${OUT:-$here/results/$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$out"
exec > >(tee "$out/run.log") 2>&1

compose() { docker compose -f "$here/compose.yml" "$@"; }
tool() { docker run --rm --network "$net" "$img" "$@"; }

if [ "$BUILD" = 1 ]; then
	echo "== building the benchmark image (first build downloads clients; takes a few minutes)"
	docker build -t "$img" -f "$here/Dockerfile" --build-arg JAVA_KAFKA_IMAGE="$JAVA_KAFKA_IMAGE" "$root"
fi

echo "== starting $KAFKA_IMAGE"
compose up -d --wait
if [ "$KEEP" != 1 ]; then trap 'compose down -v >/dev/null 2>&1 || true' EXIT; fi

{
	echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
	echo "broker: $KAFKA_IMAGE (cpus=$BROKER_CPUS)"
	echo "clients: cpus=$CLIENT_CPUS memory=$CLIENT_MEM, one at a time"
	echo "partitions: $PARTITIONS, repetitions: $REPS (+1 warm-up)"
	echo "handler: ${HANDLER:-count only}"
	echo "docker: $(docker info --format '{{.OperatingSystem}}, {{.Architecture}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes')"
	echo "host: $(uname -sm)"
	docker run --rm "$img" cat /versions.txt
} | tee "$out/env.txt"

# Load each workload's topic once; reuse it when it already holds enough data.
for wl in $WORKLOADS; do
	IFS=: read -r name n size comp <<<"$wl"
	topic="bench-$name-p$PARTITIONS"
	have=$(tool /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic "$topic" --time -1 2>/dev/null \
		| awk -F: '{s += $3} END {print s + 0}' || true) # the topic may not exist yet
	if [ "${have:-0}" -ge "$n" ]; then
		echo "== $topic already holds $have records"
		continue
	fi
	echo "== loading $topic: $n x $size B, compression=$comp, $PARTITIONS partitions"
	tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic "$topic" >/dev/null 2>&1 || true
	sleep 2
	tool /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic "$topic" \
		--partitions "$PARTITIONS" --replication-factor 1
	tool /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$topic" --num-records "$n" \
		--payload-file "/payload-$size.txt" --throughput -1 \
		--producer-props bootstrap.servers=kafka:9092 acks=1 linger.ms=20 batch.size=524288 \
		compression.type="$comp" | tail -1
done

run_one() { # client-spec workload-name topic records rep
	local spec=$1 name=$2 topic=$3 n=$4 rep=$5
	local cimg=$img
	if [[ $spec == *%* ]]; then # label:client@envs%image runs that client from another image
		cimg=${spec##*%}
		spec=${spec%\%*}
	fi
	local base=${spec%%@*} envs=()
	local label=${base%%:*} client=${base#*:}
	if [[ $spec == *@* ]]; then
		local e
		IFS=+ read -r -a e <<<"${spec#*@}"
		for x in "${e[@]}"; do envs+=(-e "$x"); done
	fi
	local group="bench-$label-$name-$rep-$RANDOM$RANDOM"
	local log="$out/$name/$label-$rep.log"
	local limits=(--rm --network "$net" --cpus "$CLIENT_CPUS" --memory "$CLIENT_MEM" -e GOMAXPROCS="$CLIENT_CPUS" ${envs[@]+"${envs[@]}"})
	mkdir -p "$out/$name"
	echo "WANT $n" >"$log"
	local code=0
	if [ "$client" = java ]; then
		docker run "${limits[@]}" "$cimg" sh -c '
			/usr/bin/time -o /tmp/t -f "TIME %e %U %S %M" \
				/opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server kafka:9092 \
				--topic "$0" --messages "$1" --group "$2" --hide-header --timeout 60000 \
				| sed "s/^/JAVA /"
			cat /tmp/t' "$topic" "$n" "$group" >>"$log" 2>&1 || code=$?
	else
		# GNU time writes to its own file, printed after the run: on the shared
		# stream its line could land inside the client's RESULT line.
		docker run "${limits[@]}" "$cimg" sh -c '
			/usr/bin/time -o /tmp/t -f "TIME %e %U %S %M" bench "$@"; c=$?
			cat /tmp/t; exit $c' sh \
			-client "$client" -brokers kafka:9092 -topic "$topic" -group "$group" \
			-records "$n" -timeout "${RUN_TIMEOUT:-10m}" $HANDLER >>"$log" 2>&1 || code=$?
	fi
	[ "$code" = 0 ] || echo "FAIL exit $code" >>"$log"
	local res
	res=$(grep -E '^(RESULT|JAVA|FAIL)' "$log" | tail -1 | cut -c1-160 || true)
	printf '%-10s %-12s rep %d  %s\n' "$name" "$label" "$rep" "$res"
	sleep 2
}

# Rep 0 warms the page cache and the broker JIT and is not reported. The
# client order rotates each repetition so drift does not favour one client.
read -r -a cl <<<"$CLIENTS"
if [ -n "$HANDLER" ]; then # the Java perf tool has no handler to slow down
	keep=()
	for c in "${cl[@]}"; do b=${c%%@*}; [ "${b#*:}" = java ] || keep+=("$c"); done
	cl=("${keep[@]}")
fi
for rep in $(seq 0 "$REPS"); do
	for wl in $WORKLOADS; do
		IFS=: read -r name n size comp <<<"$wl"
		for i in "${!cl[@]}"; do
			c=${cl[$(((i + rep) % ${#cl[@]}))]}
			run_one "$c" "$name" "bench-$name-p$PARTITIONS" "$n" "$rep"
		done
	done
done

echo "== summary"
{
	echo "# kago consumer benchmark"
	echo
	echo '```'
	cat "$out/env.txt"
	echo '```'
	docker run --rm -v "$out:/results" "$img" bench summarize /results
} >"$out/summary.md"
cat "$out/summary.md"
echo
echo "results: $out"
