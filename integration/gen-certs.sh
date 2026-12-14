#!/bin/sh
# Generates a throwaway CA and a broker certificate for the SASL_SSL
# integration tests (scripts/real-tests.sh sasl). Output: integration/certs/
# (gitignored). The broker keystore is PKCS12; kago trusts ca.pem.
set -eu
dir="$(cd "$(dirname "$0")" && pwd)/certs"
pass="kago-test"
mkdir -p "$dir"
cd "$dir"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=kago test CA" \
	-keyout ca.key -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" \
	-keyout broker.key -out broker.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > ext.cnf
openssl x509 -req -in broker.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 \
	-extfile ext.cnf -out broker.pem 2>/dev/null
openssl pkcs12 -export -in broker.pem -inkey broker.key -certfile ca.pem \
	-name broker -passout "pass:$pass" -out broker.p12
printf '%s' "$pass" > broker.creds
# Listener-scoped JAAS settings in docker-compose.sasl.yml take precedence;
# this file exists because the image insists on KAFKA_OPTS for SASL.
cat > jaas.conf <<'JAAS'
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required user_kago="kago-secret";
};
JAAS
chmod 644 broker.p12 ca.pem broker.creds jaas.conf
echo "wrote $dir/ca.pem and $dir/broker.p12"
