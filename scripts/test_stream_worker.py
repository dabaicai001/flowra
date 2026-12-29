"""Disposable real TLS PostgreSQL, independent native processes, shared checkpoints."""
import hashlib
import json
import platform
import shutil
import subprocess
import test_p02b_shared_storage as cluster
import os
from pathlib import Path
import secrets
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from test_f16_stream_io import BIN, ROOT, Checks, Native, Services, run


def scheduled(work, env, config, checks, cutover=None, has_claim=None, soak=None):
    cluster.BIN = BIN
    subprocess.run([BIN / "examples/dev_cluster"],cwd=work,check=True)
    root = work / "run/cluster"
    package = root / "processor"
    shutil.copytree(ROOT / "connectors/stream-worker-rust",package)
    binary = BIN / "flowra-stream-worker"
    shutil.copy2(binary,package / "plugin.bin")
    plugin = dict(id="org.flowra.stream.worker",version="0.1.1")
    grant = dict(artifact=dict(plugin,digest=hashlib.sha256(binary.read_bytes()).hexdigest()),
                 permission="rust-source-v1",platform="linux-"+platform.machine())
    (root / "policy.json").write_text(json.dumps([grant]))
    address = f"127.0.0.1:{cluster.free_port()}"
    processes=[]
    coordinator = root / "coordinator.json"
    try:
        for name in ("coordinator","worker-a","worker-b"):
            path=root / (name+".json")
            spec=json.loads(path.read_text())
            spec["control"]["address"]=address
            if name!="coordinator":
                spec["control"]["native_policy"]="policy.json"
            port=cluster.free_port()
            spec["management"].update(address=f"127.0.0.1:{port}",store=name+".sqlite",
                                      discovery=name+".management.json")
            path.write_text(json.dumps(spec))
            proc=subprocess.Popen([BIN/("flowra-"+spec["role"]),"--config",path],
                                  cwd=root,env=env,stdout=subprocess.DEVNULL)
            processes.append(proc)
            cluster.wait_tcp(port,10,name)
            if name=="coordinator":
                cluster.ok_invoke(coordinator,"plugins.install",{"path":str(package)})
        cluster.wait_for(lambda:len(cluster.ok_call(coordinator,["resources","list","node"])["items"])==2,
                         20,"worker registration")
        port=cluster.free_port()
        processes.append(subprocess.Popen(
            [BIN/"flowra-studio","--development","--config",coordinator,"--listen",f"127.0.0.1:{port}"],
            cwd=root,env=env,stdout=subprocess.DEVNULL))
        cluster.wait_tcp(port,10,"studio")
        if soak is not None:
            soak(coordinator, plugin, processes)
            return
        jobs=[]
        for unit in (0,1):
            job=dict(jobId="stream-"+str(unit),plugin=plugin,operation="snapshot",input={"snapshotId":"demo"},
                     placement=dict(mode="required",workerIds=["worker-a" if unit==0 else "worker-b"]),
                     perUnit=dict(slots=1,cpuMillis=1000,memoryMiB=512),
                     config=dict(config,unit=unit,run_ms=1000,session_mode='continuous-v1'),timeoutMs=30000)
            if unit == 0:
                body=json.dumps(dict(job, requestId="studio-stream-a")).encode()
                request=urllib.request.Request(f"http://127.0.0.1:{port}/api/v1/jobs/submit",
                    data=body,headers={"Content-Type":"application/json"})
                with urllib.request.urlopen(request,timeout=10) as response:
                    jobs.append(json.load(response)["result"])
            else:
                jobs.append(cluster.ok_invoke(coordinator,"jobs.submit",job))
        cutover()
        def completed(run_id):
            state=cluster.ok_call(coordinator,["runs","status","--run-id",run_id])
            if state.get("state") in ("Failed","Completed"):
                return state
        for submitted in jobs:
            done=cluster.wait_for(lambda:completed(submitted["run_id"]),40,"scheduled stream worker")
            checks.ok("scheduled "+submitted["job_id"],done["state"]=="Completed" and
                      done["result"]["snapshot"]["next"]==12 and
                      done["result"]["snapshot"]["generation"]==5 and
                      done["result"]["sessionRounds"]>=2,done)
        # A cancelled continuous session must lose its database claim and
        # release the slot even if it has already renewed at least once.
        job.update(jobId="stream-cancel", config=dict(config,generation=5,units=1,
                   unit=0,run_ms=1000,session_mode="continuous-v1"))
        cancelled=cluster.ok_invoke(coordinator,"jobs.submit",job)
        cluster.wait_for(has_claim,15,"continuous assignment")
        time.sleep(1.5)
        cluster.ok_invoke(coordinator,"jobs.cancel",{"runId":cancelled["run_id"]})
        cluster.wait_for(lambda:not has_claim(),15,"advisory lock release")
        def stopped():
            result=cluster.ok_call(coordinator,["runs","status","--run-id",cancelled["run_id"]])
            return result.get("state")=="Cancelled"
        checks.ok("cancellation after renewal releases the claim",
                  cluster.wait_for(stopped,15,"cancelled stream"))
    finally:
        for proc in reversed(processes):
            proc.terminate()
            proc.wait(timeout=10)


def verify(work, services, workers):
    checks = Checks()
    services.make_ca()
    ip = services.create_network()["pg"]
    services.leaf("pg", ip=ip, dns="pg.internal")
    pg = services.start_postgres(ip, secrets.token_hex(20))

    def sql(query):
        return services.psql(pg, sql=query).strip()

    for schema in ("stream-batches", "stream-runs"):
        services.psql(pg, file=ROOT / "ops" / (schema + ".sql"))
    password, readonly = secrets.token_hex(18), secrets.token_hex(18)
    sql(f"""
        CREATE TABLE public.events(id bigint primary key, message jsonb NOT NULL);
        CREATE TABLE public.regions(id int primary key, name text, ts bigint);
        INSERT INTO public.regions VALUES (1,'east',100),(2,'west',200);
        CREATE ROLE processor LOGIN PASSWORD '{password}';
        CREATE ROLE dim_reader LOGIN PASSWORD '{readonly}';
        GRANT SELECT ON public.regions TO dim_reader;
        GRANT USAGE ON SCHEMA flowra_io TO processor;
        GRANT SELECT,INSERT ON flowra_io.batches,flowra_io.stream_outputs TO processor;
        GRANT SELECT,INSERT,UPDATE ON flowra_io.stream_runs TO processor;
    """)
    services.psql(pg, file=ROOT / "ops/postgres-cdc.sql", extra=("--set", "source=public.events"))
    sql("GRANT USAGE ON SCHEMA flowra_cdc TO processor; GRANT SELECT ON flowra_cdc.status,flowra_cdc.changes TO processor")
    vault_key, vault, profiles = work / "vault.key", work / "vault.json", work / "profiles.json"
    tool = BIN / "flowra"
    run([tool, "security", "vault-keygen", vault_key])
    run([tool, "security", "vault-init", vault, "--key-file", vault_key])
    for name, value in {"user": "processor", "pass": password, "reader": "dim_reader", "readpass": readonly}.items():
        run([tool, "security", "vault-set", vault, "--key-file", vault_key, "--name", name],
            input=(value + "\n").encode())
    db = dict(host=ip, port=5432, database="flowra", ca=str(services.certs / "ca.crt"),
              user_secret="user", password_secret="pass")
    lookup = dict(source=dict(db, user_secret="reader", password_secret="readpass"),
                  schema="public", table="regions", keys=["id"], columns=["id","name","ts"],
                  timeout_ms=1500, queries_per_second=100)
    profile = dict(stream="demo", batches=db, endpoint=dict(kind="postgres", source=db),
                   worker=dict(binding="orders_v1", mode="envelope", source_generation=1,
                               offset=0, dimensions={"catalog":lookup}))
    profiles.write_text(json.dumps({"streams":{"orders":profile}}))
    env = dict(os.environ, FLOWRA_NATIVE_PROFILES=str(profiles), FLOWRA_VAULT=str(vault),
               FLOWRA_VAULT_KEY_FILE=str(vault_key))

    def spawn():
        proc = Native(BIN / "flowra-stream-worker", env)
        workers.append(proc)
        return proc

    main, second, control = spawn(), spawn(), spawn()
    conf = dict(sql="SELECT o.*, r.name FROM orders o LEFT JOIN LOOKUP regions r ON o.region = r.id TTL 100 TIME ts FETCH PROFILE catalog",
                profile="orders", action="run", generation=1, unit=0, units=1, poll_ms=50, run_ms=0, page_rows=10)

    def call(worker=None, error=None, **kwargs):
        worker = worker or main
        answer = worker.call("snapshot", dict(conf, **kwargs), {"snapshotId":"demo"})
        if error:
            checks.error(error, answer, error)
            return
        if not answer.get("ok"):
            raise AssertionError(answer)
        return answer["result"]["snapshot"]

    def send(*messages):
        for value in messages:
            msg = json.dumps(value).replace("'", "''")
            sql(f"INSERT INTO public.events SELECT coalesce(max(id),0)+1,'{msg}'::jsonb FROM public.events")

    def order(key):
        return {"input":"orders","record":{"region":key}}

    def outputs():
        rows = sql("SELECT b.body FROM flowra_io.stream_outputs s JOIN flowra_io.batches b USING(stream,handle) ORDER BY first_seq")
        return [row for page in rows.splitlines() for row in json.loads(page)]

    send(order(1), order(1), order(404))
    result = call()
    checks.ok("one DB hit, cache reuse, authoritative miss", result["lookup"]["queries"]==2 and
              result["lookup"]["hits"]==1 and result["next"]==3 and result["outputRows"]==3, result)
    main.close()
    main = spawn()
    sql("UPDATE public.regions SET name='new',ts=300 WHERE id=1")
    send(order(1), {"watermark":201}, order(1))
    result = call()
    checks.ok("restore, expire, refresh", result["lookup"]["queries"]==1 and result["next"]==6, result)
    send({"input":"regions","record":{"op":"delete","key":{"id":1}}},order(1))
    checks.ok("delete invalidates lookup",call()["lookup"]["queries"]==1)
    call(error="stream_plan_mismatch", sql="SELECT region,SUM(id) FROM orders GROUP BY region")
    checks.ok("scale out with cached JOIN state",call(control,action="rescale",units=2)["generation"]==2)
    call(error="stale_generation")
    conf.update(generation=2,units=2)
    send(order(1),order(2))
    result=call()
    checks.ok("one shard prepared; no partial visibility", result["next"]==8 and len(outputs())==6, result)
    main.proc.kill()
    main.proc.wait()
    main = spawn()
    checks.ok("drain waits for full page",call(control,action="rescale",units=1)["pendingUnits"]==1)
    result=call(second,unit=1)
    checks.ok("remaining shard commits once, automatic scale in", result["next"]==10 and result["generation"]==3, result)
    conf.update(generation=3,units=1)
    checks.ok("rollback before first new page",call(control,action="rollback")["units"]==2)
    conf.update(generation=4,units=2)
    scheduled_run=os.environ.get("FLOWRA_TEST_SCHEDULED")=="yes"
    if scheduled_run:
        send(order(2))
        def cutover():
            cluster.wait_for(lambda:call(control,action="status")["next"]==11,25,"initial stream page")
            time.sleep(2.3)
            send(order(1))
            cluster.wait_for(lambda:call(control,action="status")["next"]==12,15,"page after renewal")
            call(control,action="rollback",error="rollback_unavailable")
            checks.ok("scale back to one",call(control,action="rescale",units=1)["generation"]==5)
        def has_claim():
            return sql("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted")!="0"
        scheduled(work,env,conf,checks,cutover,has_claim)
    else:
        send(order(2),order(1))
        with ThreadPoolExecutor(max_workers=2) as pool:
            a = pool.submit(call, main,run_ms=650)
            b = pool.submit(call, second,unit=1,run_ms=650)
            a.result()
            b.result()
    rows=outputs()
    expected=["east","east",None,"east","new","new","new","west","west","new"]
    actual=[(item["event"]["record"]["lookup"] or {}).get("name") for item in rows]
    checks.ok("concurrent shards and ordered output",actual==expected and [x["seq"] for x in rows]==list(range(10)),actual)
    if not scheduled_run:
        call(control,action="rollback",error="rollback_unavailable")
        checks.ok("scale back to one",call(control,action="rescale",units=1)["generation"]==5)
    conf.update(generation=5,units=1)
    call(error="renewal_host_required",session_mode="continuous-v1",run_ms=1000)
    call(error="invalid_session_mode",session_mode="continuous-v1",action="drain",run_ms=1000)
    sql("REVOKE SELECT ON public.regions FROM dim_reader")
    send(order(405))
    call(error="lookup_failed")
    checks.ok("lookup failure keeps committed offset",call(control,action="status")["next"]==12)
    sql("GRANT SELECT ON public.regions TO dim_reader")
    sql("""ALTER TABLE public.regions RENAME TO original_regions;
           CREATE VIEW public.regions AS SELECT 405 AS id,'slow' AS name,300 AS ts FROM pg_sleep(5);
           GRANT SELECT ON public.regions TO dim_reader""")
    call(error="lookup_timeout")
    checks.ok("timeout is not a miss",call(control,action="status")["next"]==12)
    sql("DROP VIEW public.regions; ALTER TABLE public.original_regions RENAME TO regions")
    checks.ok("retry missing row",call()["next"]==13)
    checks.ok("drain",call(control,action="drain")["paused"])
    conf.update(generation=6)
    send(order(1))
    checks.ok("paused runner holds watermark",call()["next"]==13)
    checks.ok("resume",call(control,action="resume")["generation"]==7)
    conf.update(generation=7)
    sql("INSERT INTO flowra_io.reservations SELECT 'other',1024-count(*) FROM flowra_io.batches")
    call(error="staging_quota_exceeded")
    checks.ok("outbox quota rollback",call(control,action="status")["next"]==13 and len(outputs())==11)
    sql("DELETE FROM flowra_io.reservations WHERE stream='other'")
    checks.ok("resume from exact offset",call()["next"]==14)
    checks.ok("ordered confirmation",sql("""
        SELECT flowra_io.confirm_output(stream,first_seq,handle,digest,staging_id)
        FROM flowra_io.stream_outputs JOIN flowra_io.batches USING(stream,handle)
        WHERE first_seq=0""")=="t")
    with ThreadPoolExecutor(max_workers=1) as pool:
        alive=pool.submit(call,main,run_ms=3000)
        for i in range(100):
            if sql("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted")!="0":
                break
            time.sleep(.03)
        call(second,error="stream_unit_busy")
        send(order(2))
        for i in range(100):
            if call(control,action="status")["next"]==15:
                break
            time.sleep(.03)
        checks.ok("drain running session",call(control,action="drain")["paused"] and alive.result()["next"]==15)
    conf.update(generation=8)
    call(control,action="resume")
    conf.update(generation=9)
    call(second,action="standby",generation=10,unit=1,units=2,run_ms=100,error="standby_timeout")
    with ThreadPoolExecutor(max_workers=2) as pool:
        future=pool.submit(call,second,action="standby",generation=10,unit=1,units=2,run_ms=3000)
        for _ in range(100):
            if sql("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted")!="0":
                break
            time.sleep(.03)
        checks.ok("standby is read-only before cutover",call(control,action="status")["generation"]==9)
        checks.ok("cut over to waiting unit",call(control,action="rescale",units=2)["generation"]==10)
        conf.update(generation=10,units=2)
        send(order(2))
        local=pool.submit(call,main,run_ms=3000)
        for _ in range(100):
            if call(control,action="status")["next"]==16:
                break
            time.sleep(.03)
        checks.ok("new assignment takes over without restart",future.result()["next"]==16 and local.result()["next"]==16)
    send(order(1))
    checks.ok("pending first shard",call()["next"]==16)
    checks.ok("abort drops uncommitted parts",call(control,action="abort")["prepared"]==[False,False])
    conf.update(generation=11)
    call(control,action="resume")
    conf.update(generation=12)
    call()
    checks.ok("resume replays frozen page",call(second,unit=1)["next"]==17)
    sql("SELECT flowra_cdc.rebase('public.events')")
    call(error="source_generation_changed")
    checks.ok("rebase cannot silently replay",call(control,action="status")["next"]==17)
    services.psql(pg, file=ROOT / "ops/postgres-reconcile.sql")
    sql("""CREATE TABLE public.mirror (LIKE public.events INCLUDING ALL);
        INSERT INTO public.mirror SELECT * FROM public.events WHERE id<>1;
        UPDATE public.mirror SET message='{}' WHERE id=2;
        INSERT INTO public.mirror VALUES(108,'{}')""")
    reconcile="flowra_cdc.reconcile('public.mirror',generation,next_seq"
    report=json.loads(sql(f"SELECT {reconcile}) FROM flowra_cdc.status"))
    checks.ok("detect missing, changed, extra",all(report[k]==1 for k in ("missing","different","extra")),report)
    sql("UPDATE public.mirror SET message='[]' WHERE id=2")
    sql(f"""DO $$ BEGIN
        BEGIN
            PERFORM {reconcile},'{report["confirmation"]}') FROM flowra_cdc.status;
            RAISE EXCEPTION 'stale approval accepted';
        EXCEPTION WHEN raise_exception THEN
            IF SQLERRM<>'stale reconciliation confirmation' THEN RAISE; END IF;
        END;
    END $$""")
    report=json.loads(sql(f"SELECT {reconcile}) FROM flowra_cdc.status"))
    applied=json.loads(sql(f"SELECT {reconcile},'{report['confirmation']}') FROM flowra_cdc.status"))
    checks.ok("confirmed mirror repair after stale approval refusal",applied["applied"] and applied["remaining"]==0)
    result=json.loads(sql(f"SELECT {reconcile}) FROM flowra_cdc.status"))
    checks.ok("byte-identical mirror",result["source"]==result["mirror"] and
              all(result[k]==0 for k in ("missing","different","extra")),result)
    if os.environ.get("FLOWRA_STREAM_SOAK") == "600":
        # Rebase above established a new feed. Start from its current end
        # with an independent stream ID and an empty outbox.
        offset=int(sql("SELECT next_seq FROM flowra_cdc.status"))
        generation=int(sql("SELECT generation FROM flowra_cdc.status"))
        profile.update(stream="soak")
        profile["worker"].update(source_generation=generation, offset=offset)
        profiles.write_text(json.dumps({"streams":{"orders":profile}}))
        conf.update(generation=1,units=1,unit=0,run_ms=5000,session_mode="continuous-v1")
        def soak(coordinator, plugin, processes):
            def submit(node):
                return cluster.ok_invoke(coordinator,"jobs.submit",dict(
                    jobId="soak-"+node, plugin=plugin, operation="snapshot",input={"snapshotId":"soak"},
                    placement=dict(mode="required", workerIds=[node]),
                    perUnit=dict(slots=1,cpuMillis=1000,memoryMiB=512),config=conf,timeoutMs=30000))
            def progress():
                return int(sql("SELECT next_offset FROM flowra_io.stream_progress WHERE stream='soak'"))-offset
            first=submit("worker-a")
            cluster.wait_for(lambda:progress()==0,30,"first allocation")
            start=time.monotonic()
            for i in range(600):
                if i == 300:
                    processes[1].kill()
                    processes[1].wait(timeout=10)
                    cluster.ok_invoke(coordinator,"jobs.cancel",{"runId":first["run_id"]})
                    second=submit("worker-b")
                send({"input":"orders","record":{"region":1,"n":i}})
                if (i+1)%60 == 0:
                    print(json.dumps({"elapsed":round(time.monotonic()-start,2),
                                      "written":i+1,"committed":progress()}),flush=True)
                time.sleep(max(0,start+i+1-time.monotonic()))
            cluster.wait_for(lambda:progress()==600,30,"600 inputs committed")
            cluster.ok_invoke(coordinator,"jobs.cancel",{"runId":second["run_id"]})
            data=sql("""SELECT b.body FROM flowra_io.stream_outputs s
                JOIN flowra_io.batches b USING(stream,handle)
                WHERE s.stream='soak' ORDER BY first_seq""")
            rows=[row for page in data.splitlines() for row in json.loads(page)]
            expected=[{"seq":i,"event":{"sourceSeq":offset+i,"port":"output",
                       "record":{"main":{"region":1,"n":i},"lookup":{"name":"new"}}}} for i in range(600)]
            checks.ok("600s scheduled Worker replacement: every field, order and count",
                      rows==expected and time.monotonic()-start>=600,len(rows))
        (work/"soak").mkdir()
        scheduled(work/"soak", env, conf, checks, soak=soak)
    return len(checks.passed)


if __name__=="__main__":
    start=time.monotonic()
    with tempfile.TemporaryDirectory(prefix="flowra-stream-worker-") as tmp:
        work=Path(tmp)
        services=Services(work)
        workers=[]
        try:
            count=verify(work,services,workers)
            print(json.dumps({"ok":True,"checks":count,"seconds":round(time.monotonic()-start,2)}))
        finally:
            for worker in workers:
                worker.close()
            services.close()
