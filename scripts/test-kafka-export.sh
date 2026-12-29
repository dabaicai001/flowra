#!/usr/bin/env bash
# Linux Docker isolation only. Builds must already exist in BIN.
set -euo pipefail
: "${BIN:?set BIN to the absolute directory of the Rust executables}"
[[ $BIN = /* && -x $BIN/flowra-kafka-sink && $EUID = 0 ]] || exit 2
umask 077
root=$(mktemp -d /var/tmp/flowra-export.XXXXXXXX)
name=flowra-k01-$(openssl rand -hex 5)
cleanup() {
  for c in pg kafka mysql s3; do docker rm -fv "$name-$c" >/dev/null 2>&1 || true; done
  docker network rm "$name" >/dev/null 2>&1 || true
  [[ $root = /var/tmp/flowra-export.???????? ]] && rm -rf -- "$root"
}
trap cleanup EXIT
docker network create --internal "$name" >/dev/null
subnet=$(docker network inspect -f '{{(index .IPAM.Config 0).Subnet}}' "$name" | cut -d. -f1-3)
pg=$subnet.10
broker=$subnet.11
my=$subnet.12
s3=$subnet.13
ca=$root/ca.crt
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=k01-ca -keyout "$root/ca.key" -out "$ca" 2>/dev/null
for item in pg:$pg kafka:$broker mysql:$my s3:$s3 client:$broker; do
  d=$root/${item%:*}
  mkdir -m755 "$d"
  openssl req -newkey rsa:2048 -nodes -subj "/CN=${item%:*}.internal" -keyout "$d/server.key" -out "$d/req" 2>/dev/null
  printf 'subjectAltName=IP:%s,DNS:%s.internal\nextendedKeyUsage=serverAuth,clientAuth\n' "${item#*:}" "${item%:*}" > "$d/ext"
  openssl x509 -req -days 1 -in "$d/req" -CA "$ca" -CAkey "$root/ca.key" -CAcreateserial -extfile "$d/ext" -out "$d/server.crt" 2>/dev/null
  cp "$ca" "$d/ca.crt"
  chmod 644 "$d"/*.crt
done
mv "$root/s3/server.key" "$root/s3/rustfs_key.pem"
mv "$root/s3/server.crt" "$root/s3/rustfs_cert.pem"
chown 10001 "$root/s3"/rustfs*
chown 70 "$root/pg/server.key"
chown 999 "$root/mysql/server.key"
export POSTGRES_PASSWORD=$(openssl rand -hex 16) MYSQL_ROOT_PASSWORD=$(openssl rand -hex 16)
export RUSTFS_ACCESS_KEY=$(openssl rand -hex 12) RUSTFS_SECRET_KEY=$(openssl rand -hex 20)
run() {
  local c=$1 addr=$2
  shift 2
  docker run -d --name "$name-$c" --network "$name" --ip "$addr" --memory=1250m --cpus=2 "$@" >/dev/null
}
run pg "$pg" -v "$root/pg:/tls:ro" -e POSTGRES_PASSWORD postgres:16-alpine -c ssl=on -c ssl_cert_file=/tls/server.crt -c ssl_key_file=/tls/server.key
run mysql "$my" -v "$root/mysql:/tls:ro" -e MYSQL_ROOT_PASSWORD -e MYSQL_ROOT_HOST=% mysql:8.0 --server-id=17 --log-bin=mysql-bin --binlog-format=ROW --binlog-row-image=FULL --binlog-row-metadata=FULL --binlog-checksum=CRC32 --ssl-ca=/tls/ca.crt --ssl-cert=/tls/server.crt --ssl-key=/tls/server.key --require-secure-transport=ON
run s3 "$s3" -v "$root/s3:/tls:ro" -e RUSTFS_ACCESS_KEY -e RUSTFS_SECRET_KEY -e RUSTFS_TLS_PATH=/tls -e RUSTFS_CONSOLE_ENABLE=false rustfs/rustfs:latest
k=$root/kafka
pass=$(openssl rand -hex 16)
for c in kafka client; do
  openssl pkcs12 -export -in "$root/$c/server.crt" -inkey "$root/$c/server.key" -certfile "$ca" -out "$k/$c.p12" -passout "pass:$pass"
done
docker run --rm --network none --user 0:0 --entrypoint /opt/java/openjdk/bin/keytool -v "$k:/secrets" apache/kafka:3.9.1 -importcert -noprompt -alias ca -file /secrets/ca.crt -keystore /secrets/trust.p12 -storetype PKCS12 -storepass "$pass"
echo "$pass" >"$k/pass"
cat >"$k/client.properties" <<EOF
security.protocol=SSL
ssl.truststore.type=PKCS12
ssl.truststore.location=/etc/kafka/secrets/trust.p12
ssl.truststore.password=$pass
ssl.keystore.type=PKCS12
ssl.keystore.location=/etc/kafka/secrets/client.p12
ssl.keystore.password=$pass
ssl.key.password=$pass
EOF
chmod 644 "$k"/*.p12 "$k/pass" "$k/client.properties"
run kafka "$broker" -v "$k:/etc/kafka/secrets:ro" -e CLUSTER_ID="$(openssl rand -base64 16 | tr '+/' '-_' | tr -d '=')" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=SSL://0.0.0.0:9093,CONTROLLER://127.0.0.1:9094 \
  -e KAFKA_ADVERTISED_LISTENERS=SSL://"$broker":9093 -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,SSL:SSL \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=SSL -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9094 \
  -e KAFKA_SSL_CLIENT_AUTH=required -e KAFKA_SSL_KEYSTORE_FILENAME=kafka.p12 -e KAFKA_SSL_TRUSTSTORE_FILENAME=trust.p12 \
  -e KAFKA_SSL_KEYSTORE_CREDENTIALS=pass -e KAFKA_SSL_KEY_CREDENTIALS=pass -e KAFKA_SSL_TRUSTSTORE_CREDENTIALS=pass \
  -e KAFKA_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_SSL_TRUSTSTORE_TYPE=PKCS12 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false -e KAFKA_HEAP_OPTS="-Xmx384m -Xms128m" apache/kafka:3.9.1
until_ready(){
  for _ in {1..60}; do if "$@" >/dev/null 2>&1; then return; fi; sleep 1; done
  echo "service timeout: $1"; docker ps -a --filter "network=$name"; exit 1
}
pgsql(){ docker exec -i "$name-pg" psql -X -q -U postgres -v ON_ERROR_STOP=1 "$@"; }
mysql(){ docker exec -i "$name-mysql" sh -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD exec mysql -uroot' ; }
bucket(){ curl -fsS --max-time 4 --noproxy "*" --cacert "$ca" --aws-sigv4 aws:amz:us-east-1:s3 --config - -X PUT "https://$s3:9000/orders" <<<"user = \"$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY\""; }
until_ready bucket
pg_ready(){ docker exec "$name-pg" sh -c 'grep -q postgres /proc/1/comm' && pgsql -c 'SELECT 1'; }
until_ready pg_ready
pgsql -c 'CREATE TABLE orders(id bigint PRIMARY KEY, price int); INSERT INTO orders VALUES(1,10);'
pgsql -v source=public.orders < ops/postgres-cdc.sql
pgsql <ops/stream-batches.sql
pgsql <ops/kafka-export.sql
pgsql <ops/kafka-mirror-postgres.sql
pgsql -c "INSERT INTO flowra_io.mirror_offsets(stream) VALUES('orders0'),('orders3');"
pgsql -c "INSERT INTO flowra_io.export_heads(stream,sync_id) SELECT 'orders'||i,'orders'||i FROM generate_series(0,5) i;"
mysql_ready(){ mysql <<<"select 1" && docker exec "$name-mysql" sh -c 'grep -q mysqld /proc/1/comm'; }
until_ready mysql_ready
mysql <<<"CREATE DATABASE shop; CREATE TABLE shop.orders(id BIGINT PRIMARY KEY,price INT); INSERT INTO shop.orders VALUES(1,10);"
mysql < <(echo 'USE shop;'; cat ops/kafka-mirror-mysql.sql; echo "INSERT INTO flowra_mirror_offsets(stream) VALUES('orders0'),('orders3');")
kafka_ready(){ docker logs "$name-kafka" 2>&1 | grep 'Kafka Server started'; }
until_ready kafka_ready
docker exec "$name-kafka" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$broker:9093" --command-config /etc/kafka/secrets/client.properties --create --topic orders --partitions 6 --replication-factor 1
vault(){ "$BIN/flowra" security "$@" >/dev/null; }
vault vault-keygen "$root/key"
vault vault-init "$root/vault" --key-file "$root/key"
put(){ vault vault-set "$root/vault" --key-file "$root/key" --name "$1" <<<"$2"; }
put pgu postgres; put pgp "$POSTGRES_PASSWORD"; put myu root; put myp "$MYSQL_ROOT_PASSWORD"
put access "$RUSTFS_ACCESS_KEY"; put secret "$RUSTFS_SECRET_KEY"; put client "$(cat "$root/client/server.key")"
unset POSTGRES_PASSWORD MYSQL_ROOT_PASSWORD RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY
export K01_ROOT=$root K01_SUBNET=$subnet K01_NAME=$name
cargo test --locked -p flowra-stream-io --test kafka_export -- --ignored --nocapture
# Each destination contains one surviving NULL-valued order plus 3,600 distinct burst keys.
for stream in orders0 orders3; do
  [[ $(pgsql -At -c "SELECT count(*) FROM flowra_io.mirror_rows WHERE stream='$stream' AND row_key::jsonb=jsonb_build_object('id',document->'id') AND ((document->>'id'='1' AND document->'price'='null'::jsonb) OR (document->>'id')::bigint BETWEEN 100 AND 3699 AND document->>'id'=document->>'price')") = 3601 ]]
  [[ $(pgsql -At -c "SELECT count(*) FROM flowra_io.mirror_rows WHERE stream='$stream'") = 3601 ]]
  [[ $(mysql <<<"SELECT COUNT(*), SUM(JSON_EXTRACT(CONVERT(row_key USING utf8mb4),'$.id')=document->'$.id' AND ((document->>'$.id'='1' AND JSON_TYPE(document->'$.price')='NULL') OR (document->>'$.id' BETWEEN 100 AND 3699 AND document->>'$.id'=document->>'$.price'))) FROM shop.flowra_mirror_rows WHERE stream='$stream';" | tail -1) = $'3601\t3601' ]]
done
echo 'PASS four mirror comparisons'
