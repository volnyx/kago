# syntax=docker/dockerfile:1
# One image holds every benchmarked client, the Java tools and GNU time, so
# all clients run with the same OS, libc, CPU and memory limits.
# Build context is the repository root:  docker build -f bench/Dockerfile .
ARG JAVA_KAFKA_IMAGE=apache/kafka:4.4.0
FROM ${JAVA_KAFKA_IMAGE} AS kafkadist

FROM golang:1-bookworm AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
COPY internal ./internal
COPY bench ./bench
WORKDIR /src/bench
# Third-party clients at their latest release; versions are recorded below.
RUN go get github.com/twmb/franz-go/pkg/kgo@latest \
           github.com/IBM/sarama@latest \
           github.com/segmentio/kafka-go@latest \
           github.com/confluentinc/confluent-kafka-go/v2/kafka@latest \
           github.com/klauspost/compress@latest \
 && go mod tidy \
 && CGO_ENABLED=1 go build -tags thirdparty -trimpath -o /out/bench . \
 && { go version; go list -m github.com/twmb/franz-go github.com/IBM/sarama \
        github.com/segmentio/kafka-go github.com/confluentinc/confluent-kafka-go/v2 \
        github.com/klauspost/compress; } > /out/versions.txt

FROM eclipse-temurin:21-jre-noble
RUN apt-get update && apt-get install -y --no-install-recommends time \
 && rm -rf /var/lib/apt/lists/*
COPY --from=kafkadist /opt/kafka /opt/kafka
COPY --from=build /out/bench /usr/local/bin/bench
COPY --from=build /out/versions.txt /versions.txt
COPY bench/gen-payload.sh /usr/local/bin/gen-payload
RUN chmod +x /usr/local/bin/gen-payload \
 && gen-payload 512 20000 > /payload-512.txt \
 && gen-payload 100 20000 > /payload-100.txt \
 && gen-payload 4096 5000 > /payload-4096.txt \
 && ls /opt/kafka/libs | grep '^kafka-clients' | sed 's/^/java client: /' >> /versions.txt \
 && java -version 2>&1 | head -1 | sed 's/^/jvm: /' >> /versions.txt
