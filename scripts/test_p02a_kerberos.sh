#!/usr/bin/env bash
# Linux only. Test-only realm, database, keytabs and ticket cache.
set -euo pipefail
umask 077
dir=$(mktemp -d)
pid=
container=
cleanup() {
  if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null || true; fi
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi
  rm -rf -- "$dir"
}
trap cleanup EXIT
port=$(shuf -i 20000-45000 -n 1)
export KRB5_CONFIG="$dir/krb5.conf" KRB5_KDC_PROFILE="$dir/kdc.conf"
export KRB5CCNAME="FILE:$dir/cc"
export KRB5RCACHEDIR="$dir" FLOWRA_TEST_KDC=isolated
cat > "$KRB5_CONFIG" <<EOF
[libdefaults]
 default_realm = FLOWRA.TEST
 dns_lookup_realm = false
 dns_lookup_kdc = false
 dns_canonicalize_hostname = false
 rdns = false
[realms]
 FLOWRA.TEST = {
  kdc = 127.0.0.1:$port
 }
EOF
cat > "$KRB5_KDC_PROFILE" <<EOF
[logging]
 kdc = STDERR
[kdcdefaults]
 kdc_listen = 127.0.0.1:$port
 kdc_tcp_listen = 127.0.0.1:$port
[realms]
 FLOWRA.TEST = {
  database_name = $dir/principal
  key_stash_file = $dir/stash
  acl_file = $dir/acl
 }
EOF
if [[ -n "${FLOWRA_TEST_KDB_MODULE_DIR:-}" ]]; then
  printf '[dbmodules]\n db_module_dir = %s\n' "$FLOWRA_TEST_KDB_MODULE_DIR" >> "$KRB5_KDC_PROFILE"
fi
secret=$(openssl rand -hex 32)
printf '%s\n%s\n' "$secret" "$secret" | kdb5_util create -s
unset secret
for principal in flowra HTTP/namenode.flowra.test; do
  kadmin.local -q "addprinc -randkey $principal"
  kadmin.local -q "ktadd -k $dir/${principal%%/*}.keytab $principal"
done
export KRB5_KTNAME="FILE:$dir/HTTP.keytab"
krb5kdc -n -P "$dir/pid" &
pid=$!
for i in {1..20}; do
  kill -0 "$pid"
  if kinit -k -t "$dir/flowra.keytab" flowra; then break; fi
  sleep 0.2
done
klist -s
cargo test --locked -p flowra-store --features kerberos --test hdfs_security genuine_kerberos_ticket_is_accepted_by_the_http_service -- --ignored --exact

# Apache Hadoop in host networking, with *all* listeners on loopback.
# Only isolated service material is mounted. The KDC database stays outside.
fixture="$dir/fixture"
mkdir "$fixture"
cp "$KRB5_CONFIG" "$fixture/krb5.conf"
for principal in hadoop/localhost HTTP/localhost; do
  kadmin.local -q "addprinc -randkey $principal"
  kadmin.local -q "ktadd -k $fixture/service.keytab $principal"
done
mapfile -t ports < <(shuf -i 20000-44999 -n 5)
rpc=${ports[0]}
nn=${ports[1]}
dn=${ports[2]}
xml() {
  echo '<configuration>'
  while (( $# )); do
    printf '<property><name>%s</name><value>%s</value></property>\n' "$1" "$2"
    shift 2
  done
  echo '</configuration>'
}
auth_rules=$'RULE:[2:$1@$0](.*@FLOWRA[.]TEST$)s/@.*//\nRULE:[1:$1@$0](.*@FLOWRA[.]TEST$)s/@.*//\nDEFAULT'
xml fs.defaultFS "hdfs://localhost:$rpc" hadoop.security.authentication kerberos \
  hadoop.security.authorization true hadoop.rpc.protection privacy \
  hadoop.security.auth_to_local "$auth_rules" > "$fixture/core-site.xml"
xml dfs.namenode.rpc-address "localhost:$rpc" dfs.http.policy HTTPS_ONLY \
  dfs.namenode.https-address "localhost:$nn" dfs.datanode.https.address "localhost:$dn" \
  dfs.datanode.address "localhost:${ports[3]}" dfs.datanode.ipc.address "localhost:${ports[4]}" \
  dfs.datanode.hostname localhost dfs.client.use.datanode.hostname true dfs.replication 1 \
  dfs.namenode.kerberos.principal hadoop/localhost@FLOWRA.TEST \
  dfs.datanode.kerberos.principal hadoop/localhost@FLOWRA.TEST \
  dfs.namenode.keytab.file /fixture/service.keytab dfs.datanode.keytab.file /fixture/service.keytab \
  dfs.web.authentication.kerberos.principal HTTP/localhost@FLOWRA.TEST \
  dfs.web.authentication.kerberos.keytab /fixture/service.keytab \
  dfs.web.authentication.simple.anonymous.allowed false \
  hadoop.http.authentication.type kerberos \
  hadoop.http.authentication.kerberos.principal HTTP/localhost@FLOWRA.TEST \
  hadoop.http.authentication.kerberos.keytab /fixture/service.keytab \
  hadoop.http.authentication.simple.anonymous.allowed false \
  dfs.namenode.kerberos.internal.spnego.principal HTTP/localhost@FLOWRA.TEST \
  dfs.block.access.token.enable true dfs.data.transfer.protection privacy \
  dfs.namenode.name.dir /tmp/nn dfs.datanode.data.dir /tmp/dn > "$fixture/hdfs-site.xml"
# Temporary PKCS12 for the disposable test cluster. Only the certificate is
# used by the client. The ephemeral private key never enters the workspace.
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
  -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' -addext 'basicConstraints=critical,CA:false' \
  -keyout "$dir/ssl.key" -out "$dir/cert.pem" 2>/dev/null
export FIXTURE_PWD=$(openssl rand -hex 24)
openssl pkcs12 -export -in "$dir/cert.pem" -inkey "$dir/ssl.key" -out "$fixture/node.p12" \
  -passout env:FIXTURE_PWD -keypbe PBE-SHA1-3DES -certpbe PBE-SHA1-3DES -macalg sha1
xml ssl.server.keystore.location /fixture/node.p12 ssl.server.keystore.type PKCS12 \
  ssl.server.keystore.password "$FIXTURE_PWD" ssl.server.keystore.keypassword "$FIXTURE_PWD" > "$fixture/ssl-server.xml"
unset FIXTURE_PWD
chmod 755 "$fixture"
chmod 444 "$fixture"/*
container=$(docker run -d --rm --network host --entrypoint bash -v "$fixture:/fixture:ro" \
  -e KRB5_CONFIG=/fixture/krb5.conf -e 'HADOOP_OPTS=-Djava.security.krb5.conf=/fixture/krb5.conf -Djava.net.preferIPv4Stack=true' \
  apache/hadoop:3.3.6 -ec '
  cp /fixture/*.xml /opt/hadoop/etc/hadoop/
  hdfs namenode -format -nonInteractive >/tmp/format.log 2>&1 || { tail /tmp/format.log; exit 1; }
  hdfs datanode &
  exec hdfs namenode')
ready=false
for i in {1..90}; do
  if docker exec "$container" bash -ec 'kinit -k -t /fixture/service.keytab hadoop/localhost && hdfs dfsadmin -report | grep -q "Live datanodes (1)" && hdfs dfs -mkdir -p /flowra && hdfs dfs -chown flowra /flowra' >/dev/null 2>&1; then
    ready=true
    break
  fi
  if ! docker inspect "$container" >/dev/null 2>&1; then break; fi
  sleep 1
done
if [[ $ready != true ]]; then
  docker logs --tail 40 "$container" 2>&1 | grep -E 'ERROR|Exception|FATAL|WARN' || true
  exit 1
fi
export FLOWRA_TEST_NN="https://localhost:$nn" FLOWRA_TEST_DN="$dn" FLOWRA_TEST_CA="$dir/cert.pem"
cargo test --locked -p flowra-store --features kerberos --test hdfs_security secured_hadoop -- --ignored --exact
