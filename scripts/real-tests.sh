#!/usr/bin/env bash
# kago against real brokers in Docker: the same steps as `make integration-matrix`,
# plus the unit suite on this machine. Needs Docker and Go 1.26+.
#
#   scripts/real-tests.sh              # everything (about 15-25 minutes)
#   scripts/real-tests.sh 4.0 sasl     # just some steps
#
# Steps: unit 2.4 3.9 4.0 4.4 sasl. Log: test-results/real-<timestamp>.log
set -uo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

command -v go >/dev/null || { echo "Go 1.26+ is needed (brew install go)"; exit 1; }
command -v docker >/dev/null || { echo "Docker is needed"; exit 1; }

mkdir -p test-results
log="test-results/real-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee "$log") 2>&1
echo "go: $(go version)"
echo "docker: $(docker info --format '{{.OperatingSystem}}, {{.Architecture}}, {{.NCPU}} CPUs')"

gotest() { go test -tags integration -race -count=1 -v "$@" ./integration; }

with_compose() { # file [env...] -- command...
	local file=$1; shift
	local env=()
	while [ "$1" != -- ]; do env+=("$1"); shift; done
	shift
	env "${env[@]}" docker compose -f "$file" up -d --wait || {
		env "${env[@]}" docker compose -f "$file" logs --tail 60
		env "${env[@]}" docker compose -f "$file" down -v
		return 1
	}
	"$@"; local s=$?
	env "${env[@]}" docker compose -f "$file" down -v >/dev/null 2>&1
	return $s
}

apache() { # image: single-node and three-node suites
	local s=0
	with_compose docker-compose.yml KAFKA_IMAGE="$1" -- gotest -run TestSingle || s=1
	with_compose docker-compose.3.yml KAFKA_IMAGE="$1" -- \
		env KAGO_BROKERS=localhost:19092,localhost:29092,localhost:39092 \
		go test -tags integration -race -count=1 -v -run TestThree ./integration || s=1
	return $s
}

sasl() {
	./integration/gen-certs.sh || return 1
	docker compose -f docker-compose.sasl.yml up -d --wait || {
		docker compose -f docker-compose.sasl.yml logs --tail 60
		docker compose -f docker-compose.sasl.yml down -v
		return 1
	}
	docker exec kago-kafka-sasl /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter \
		--add-config 'SCRAM-SHA-512=[iterations=8192,password=kago-secret]' --entity-type users --entity-name kago
	KAGO_SASL_BROKERS=localhost:9094 KAGO_CA="$root/integration/certs/ca.pem" \
		go test -tags integration -race -count=1 -v -run TestSASL ./integration
	local s=$?
	docker compose -f docker-compose.sasl.yml down -v >/dev/null 2>&1
	return $s
}

step() {
	case $1 in
	unit) go vet ./... && go test -race -count=1 ./... ;;
	2.4) with_compose docker-compose.2.4.yml KAGO_LEGACY_TOOLS=1 -- env KAGO_LEGACY_TOOLS=1 \
		go test -tags integration -race -count=1 -v -run TestSingle ./integration ;;
	3.9) apache apache/kafka:3.9.1 ;;
	4.0) apache apache/kafka:4.0.0 ;;
	4.4) apache apache/kafka:4.4.0 ;;
	sasl) sasl ;;
	*) echo "unknown step $1"; return 2 ;;
	esac
}

steps=("$@")
[ ${#steps[@]} -gt 0 ] || steps=(unit 2.4 3.9 4.0 4.4 sasl)
results=()
for s in "${steps[@]}"; do
	echo; echo "=================== $s"
	start=$(date +%s)
	if step "$s"; then r=PASS; else r=FAIL; fi
	results+=("$r  $s  ($(( $(date +%s) - start ))s)")
done

echo; echo "=================== summary"
printf '%s\n' "${results[@]}"
echo "log: $log"
