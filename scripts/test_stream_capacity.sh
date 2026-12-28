#!/usr/bin/env bash
# Use only a disposable PostgreSQL instance with no published ports or host mounts.
set -euo pipefail
cd "$(dirname "$0")/.."
pg=$(docker run --rm -d --network none --tmpfs /var/lib/postgresql/data:rw,size=512m \
    --memory=768m --cpus=2 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16-alpine)
trap 'docker rm -f "$pg" >/dev/null' EXIT
for _ in {1..60}; do
    if docker exec "$pg" pg_isready -q -h 127.0.0.1 -U postgres; then break; fi
    sleep 0.5
done
sql() { docker exec -i "$pg" psql -X -qAt -U postgres -v ON_ERROR_STOP=1 "$@"; }
sql <<'SQL'
SELECT version();
CREATE ROLE plugin;
CREATE TABLE public.orders(id bigint PRIMARY KEY,amount integer);
INSERT INTO public.orders SELECT i,0 FROM generate_series(1,99999) i;
SQL
sql -v source=public.orders < ops/postgres-cdc.sql
sql < ops/stream-batches.sql
sql <<'SQL'
GRANT USAGE ON SCHEMA flowra_io,flowra_cdc TO plugin;
GRANT SELECT,INSERT ON flowra_io.batches TO plugin;
GRANT SELECT ON flowra_cdc.status,flowra_cdc.changes TO plugin;
UPDATE public.orders SET amount=1 WHERE id=1;
UPDATE public.orders SET amount=2 WHERE id=1;
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM flowra_cdc.status WHERE valid AND snapshot_end=99999
      AND next_seq=100001 AND remaining_changes=99998)
      OR (SELECT count(*) FROM flowra_cdc.changes)<>100001 THEN
        RAISE EXCEPTION 'snapshot charged to live change budget';
    END IF;
    UPDATE flowra_cdc.feed SET max_changes=2;
    BEGIN
        UPDATE public.orders SET amount=3 WHERE id=1;
        RAISE EXCEPTION 'quota bypass';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    IF (SELECT amount FROM public.orders WHERE id=1)<>2 THEN RAISE EXCEPTION 'partial commit'; END IF;
    BEGIN
        PERFORM flowra_cdc.release_prefix(1,0,100002);
        RAISE EXCEPTION 'future offset accepted';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM<>'invalid or stale CDC retention boundary' THEN RAISE; END IF;
    END;
    IF flowra_cdc.release_prefix(1,0,100000)<>100000 THEN RAISE EXCEPTION 'wrong prefix'; END IF;
    UPDATE public.orders SET amount=3 WHERE id=1;
    IF (SELECT array_agg(seq ORDER BY seq) FROM flowra_cdc.changes)<>ARRAY[100000,100001]::bigint[]
       OR NOT EXISTS (SELECT FROM flowra_cdc.changes WHERE seq=100001
         AND event->'before'->>'amount'='2' AND event->'after'->>'amount'='3') THEN
        RAISE EXCEPTION 'bad resume';
    END IF;
    PERFORM flowra_cdc.rebase('public.orders');
    BEGIN
        PERFORM flowra_cdc.release_prefix(1,100002,100003);
        RAISE EXCEPTION 'wrong generation accepted';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM<>'invalid or stale CDC retention boundary' THEN RAISE; END IF;
    END;
    IF NOT EXISTS (SELECT FROM flowra_cdc.status WHERE valid AND generation=2 AND floor_seq=100002
        AND remaining_changes=2 AND next_seq=200001) THEN RAISE EXCEPTION 'rebase capacity'; END IF;
    BEGIN
        PERFORM flowra_cdc.rebase('public.orders');
        RAISE EXCEPTION 'unreleased generations accumulated';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM<>'archive and release previous CDC generation before rebase' THEN RAISE; END IF;
    END;
    IF flowra_cdc.release_prefix(2,100002,100002)<>2 THEN RAISE EXCEPTION 'archive mismatch'; END IF;
    IF has_function_privilege('plugin','flowra_cdc.release_prefix(bigint,bigint,bigint)','EXECUTE')
      OR has_function_privilege('plugin','flowra_io.release_batch(text,text,text,bigint)','EXECUTE')
      OR has_table_privilege('plugin','flowra_io.batches','DELETE') THEN
        RAISE EXCEPTION 'plugin may retire live data';
    END IF;
END $$;
SELECT 'CDC snapshot, DML, full rollback, retention, retry, rebase and permissions OK';

INSERT INTO flowra_io.reservations VALUES ('other',1);
SET ROLE plugin;
INSERT INTO flowra_io.batches(stream,handle,digest,body)
    SELECT 'busy',md5(i::text),repeat(md5(i::text),2),'[]' FROM generate_series(1,1023) i;
DO $$
BEGIN
    BEGIN
        INSERT INTO flowra_io.batches(stream,handle,digest,body)
            VALUES ('busy',md5('1024'),repeat(md5('1024'),2),'[]');
        RAISE EXCEPTION 'reservation stolen';
    EXCEPTION WHEN SQLSTATE 'P1024' THEN NULL;
    END;
END $$;
INSERT INTO flowra_io.batches(stream,handle,digest,body)
    VALUES ('other',md5('x'),repeat(md5('x'),2),'[]');
INSERT INTO flowra_io.batches(stream,handle,digest,body)
    VALUES ('other',md5('x'),repeat(md5('x'),2),'[]') ON CONFLICT DO NOTHING;
RESET ROLE;
DO $$
DECLARE old flowra_io.batches;
BEGIN
    SELECT * INTO STRICT old FROM flowra_io.batches WHERE stream='busy' AND handle=md5('1');
    IF flowra_io.release_batch('busy',old.handle,'bad',old.staging_id)
       OR NOT flowra_io.release_batch('busy',old.handle,old.digest,old.staging_id)
       THEN RAISE EXCEPTION 'release mismatch'; END IF;
    INSERT INTO flowra_io.batches(stream,handle,digest,body)
        VALUES ('busy',old.handle,old.digest,old.body);
    IF flowra_io.release_batch('busy',old.handle,old.digest,old.staging_id)
        THEN RAISE EXCEPTION 'stale retirement removed restaged batch'; END IF;
    IF (SELECT count(*) FROM flowra_io.batches)<>1024 THEN RAISE EXCEPTION 'wrong occupancy'; END IF;
    PERFORM flowra_io.release_batch(stream,handle,digest,staging_id)
        FROM flowra_io.batches WHERE stream='busy' AND handle=md5('2');
END $$;
SELECT 'staging reservation, full replay and retirement OK';
SQL
# Last free slot, two competing transactions. Exactly one may commit.
race() {
    sql -c "INSERT INTO flowra_io.batches(stream,handle,digest,body)
      VALUES ('busy',md5('$1'),repeat(md5('$1'),2),'[]')" 2>&1
}
compete() {
    local msg
    if msg=$(race "$1"); then return 0; fi
    if [[ $msg != *"staging quota exceeded"* ]]; then echo "$msg" >&2; return 1; fi
}
compete left & first=$!
compete right
wait "$first"
[[ $(sql -c "SELECT count(*) FROM flowra_io.batches") == 1024 ]]
[[ $(sql -c "SELECT count(*) FROM flowra_io.batches WHERE handle IN (md5('left'),md5('right'))") == 1 ]]
echo 'concurrent admission OK'

# Optional v1 fixture directory from git archive e296280 ops/
if [[ $# -eq 1 ]]; then
    sql -c 'CREATE DATABASE legacy'
    sql -d legacy -c 'CREATE TABLE public.orders(id int PRIMARY KEY); INSERT INTO public.orders VALUES (1),(2)'
    sql -d legacy -v source=public.orders < "$1/postgres-cdc.sql"
    sql -d legacy < "$1/stream-batches.sql"
    sql -d legacy <<'SQL'
INSERT INTO public.orders VALUES (3);
INSERT INTO flowra_io.batches(stream,handle,digest,body)
    VALUES ('old',md5('old'),repeat(md5('old'),2),'[]');
GRANT USAGE ON SCHEMA flowra_io,flowra_cdc TO plugin;
GRANT SELECT, INSERT ON flowra_io.batches TO plugin;
GRANT SELECT ON flowra_cdc.status,flowra_cdc.changes TO plugin;
SQL
    sql -d legacy -v upgrade_capacity=true < ops/postgres-cdc.sql
    sql -d legacy -v upgrade_capacity=true < ops/stream-batches.sql
    sql -d legacy <<'SQL'
INSERT INTO public.orders VALUES (4);
SET ROLE plugin;
INSERT INTO flowra_io.batches(stream,handle,digest,body)
    VALUES ('new',md5('new'),repeat(md5('new'),2),'[]');
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM flowra_cdc.status WHERE valid AND snapshot_end=2
        AND remaining_changes=99998 AND floor_seq=0 AND next_seq=4)
        OR (SELECT count(*) FROM flowra_io.batches)<>2
        OR NOT EXISTS (SELECT FROM flowra_io.batches WHERE stream='old'
            AND handle=md5('old') AND body='[]' AND staging_id IS NOT NULL)
        OR (SELECT array_agg(seq ORDER BY seq) FROM flowra_cdc.changes)<>ARRAY[0,1,2,3]::bigint[]
        THEN RAISE EXCEPTION 'v1 migration mismatch'; END IF;
END $$;
SELECT 'v1 upgrade, grants and restart OK';
SQL
fi
