"""Target account, once per hop: mount the shares, copy the pack, recreate the databases with the same names,
copy table data, recreate every other object, unpack stage and Streamlit files, then relay the same shares
to the next account. Nothing is packed again. Tasks and alerts stay suspended.
Pack format 2: stage files are rebuilt inside the warehouse (UDTF BINARY_TO_FILE + COPY FILES) in batches that are
logged in MIGRATION_PACK.CORE.PROGRESS, so a re-run continues. Packs without a format (v1) use the old client path.

usage: python unpack.py --source ORG.ACCT [--next-account ORG.ACCT] [--connection NAME] [--warehouse WH]
                        [--size MEDIUM] [--verify size|full] [--images ALL|NONE] [--skip-files] [--force]
                        [--submit --pool SYSTEM_COMPUTE_POOL_CPU]
  --source is the account that shares MIG_PACK + MIG_<DB> with this one (the source, or the previous hop)."""
import argparse, json, os, re, sys, tempfile, time

from common import (BLOBS, COPY_FILES_MAX, FILES, HASH_UDTF, IMAGE_KEY, MARKER, PACK_DB, PACK_SHARE, PACK_TABLE, PART,
                    TYPE_ORDER, UNPACK_UDTF, blob_to_local, complete_paths, die, docker, docker_login, done_batches,
                    ensure_pack_db, ensure_v2_tables, fqn, get_session, job_args, list_query_id, lit, log, mark_done,
                    q, read_bytes, read_to_file, run, share_name, submit, use_size)

SRC_PACK_DB = "MIG_SRC_PACK"
MAX_PASSES = 4  # objects that fail on dependencies are retried; stop when a pass makes no progress
COPY_TRIES = 3  # per unpack statement; data errors (SHA-256, part order) are not retried
PARALLEL = 1  # COPY FILES statements at once; set by --parallel (3 was slower in the 19-Nov test)
BIG_THREADS = 8  # parallel part-range fetches per file over 5 GB (20-Nov test: 8 threads, 196 s fetch for 14 GB)


def src_db(db):
    return f"MIG_SRC_{db}".upper()


def mount(s, source):
    run(s, f"CREATE DATABASE IF NOT EXISTS {SRC_PACK_DB} FROM SHARE {source}.{PACK_SHARE}")
    manifest = json.loads(read_bytes(s, f"{SRC_PACK_DB}.CORE.CHUNKS", "manifest.json"))
    for db in manifest["databases"]:
        run(s, f"CREATE DATABASE IF NOT EXISTS {src_db(db)} FROM SHARE {source}.{share_name(db)}")
    return manifest


class V2:
    """Where the format 2 file parts are read from: the mounted share, or the own copy when relaying."""
    blobs = f"{SRC_PACK_DB}.CORE.BLOBS"
    files = f"{SRC_PACK_DB}.CORE.FILES"


def copy_pack_v2(s, manifest, relaying):
    """DDL and Streamlit parts (CHUNKS) are always copied. File parts are read from the share directly; an own
    copy (CTAS) is made only with --next-account, because the relay must not depend on the previous account."""
    stages = {f"{o['db']}.{o['schema']}.{o['name']}": o["totals"] for o in manifest["objects"] if o.get("totals")}
    have = {r["K"]: r for r in run(s, f"SELECT STAGE_KEY K, COUNT(*) N, COALESCE(SUM(SIZE), 0) B, "
                                      f"COUNT_IF(SHA256 IS NULL) X FROM {V2.files} GROUP BY 1")}
    bad = [k for k, t in stages.items() if t["count"] and (k not in have or int(have[k]["N"]) != t["count"]
                                                         or int(have[k]["B"]) != t["bytes"] or have[k]["X"])]
    if bad:
        die(f"{len(bad)} stages are incomplete in the shared pack (pack still running?): {bad[:5]}")
    copy_pack(s, manifest, streamlit_only=True)
    ensure_v2_tables(s)
    if relaying:
        # INSERT into the tables ensure_v2_tables made: CTAS from the shared table types DATA as the 8 MB default
        # BINARY and fails on 48 MiB parts (100145 "too long and would be truncated", seen 20-Nov-2026).
        for src, own in ((V2.files, FILES), (V2.blobs, BLOBS)):
            run(s, f"TRUNCATE TABLE {own}")
            run(s, f"INSERT INTO {own} SELECT * FROM {src}")
        a, b = (run(s, f"SELECT COUNT(*) N, COALESCE(SUM(LENGTH(DATA)), 0) B FROM {t}")[0] for t in (V2.blobs, BLOBS))
        if a["N"] != b["N"] or a["B"] != b["B"]:
            die("own BLOBS copy differs from the share")
        V2.blobs, V2.files = BLOBS, FILES
        log(f"own copy of file parts made for the relay: {b['N']} rows, {b['B'] / 1e9:.2f} GB")
    s.sql(UNPACK_UDTF).collect()


def copy_pack(s, manifest, streamlit_only=False):
    """Own copy first: the share stops when the previous account expires; this copy is what we relay."""
    src = f"{SRC_PACK_DB}.CORE.CHUNKS"
    expected = {f"files/{o['db']}/{o['schema']}/{o['name']}/{f['path']}" if o["type"] == "STAGE"
                else f"streamlit/{o['db']}/{o['schema']}/{o['name']}/{f['path']}": f["size"]
                for o in manifest["objects"] for f in o.get("files", [])
                if not streamlit_only or o["type"] == "STREAMLIT"}
    have = complete_paths(s, src)
    missing = [p for p, size in expected.items() if have.get(p) != size]
    if missing:
        die(f"{len(missing)} files are incomplete in the shared pack (pack still running?): {missing[:5]}")
    ensure_pack_db(s)
    run(s, f"CREATE OR REPLACE TABLE {PACK_TABLE} AS SELECT * FROM {src}")
    if complete_paths(s, PACK_TABLE) != have:
        die("own pack copy differs from the share")
    log(f"pack copied: {len(have)} paths")


def check_target_dbs(s, manifest, force):
    existing = {r["name"]: r["comment"] for r in run(s, "SHOW DATABASES")}
    for db in manifest["databases"]:
        if db in existing and existing[db] != MARKER and not force:
            die(f"database {db} exists here and was not made by this skill; use --force to write into it")
        run(s, f"CREATE DATABASE IF NOT EXISTS {fqn(db)} COMMENT = '{MARKER}'")


def ddl_of(s, o):
    return read_bytes(s, PACK_TABLE, f"ddl/{o['db']}/{o['schema']}/{o['type']}/{o['name']}{o.get('signature', '')}.sql") \
        .decode("utf-8")


def create_table(s, o, ddl):
    run(s, ddl)
    target, source = fqn(o["db"], o["schema"], o["name"]), fqn(src_db(o["db"]), o["schema"], o["name"])
    run(s, f"INSERT INTO {target} SELECT * FROM {source}")
    a = run(s, f"SELECT COUNT(*) N FROM {target}")[0]["N"]
    b = run(s, f"SELECT COUNT(*) N FROM {source}")[0]["N"]
    if a != b:
        raise RuntimeError(f"row count {a} != source {b}")


def put_files(s, prefix, stage, files):
    with tempfile.TemporaryDirectory() as tmp:
        for f in files:
            sub = os.path.dirname(f["path"]).replace("\\", "/")
            local = os.path.join(tmp, os.path.basename(f["path"]))
            read_to_file(s, PACK_TABLE, f"{prefix}/{f['path']}", local)
            if os.path.getsize(local) != f["size"]:
                raise RuntimeError(f"{f['path']}: rebuilt {os.path.getsize(local)} bytes, expected {f['size']}")
            s.file.put(local, f"{stage}/{sub}".rstrip("/") + "/", auto_compress=False, overwrite=True)
            os.remove(local)


def unpack_stage_v2(s, o, verify):
    key, stage = f"{o['db']}.{o['schema']}.{o['name']}", f"@{fqn(o['db'], o['schema'], o['name'])}"
    batches = run(s, f"SELECT BATCH_ID, COUNT(*) N, SUM(SIZE) B FROM {V2.files} WHERE STAGE_KEY = ? "
                     "GROUP BY BATCH_ID ORDER BY BATCH_ID", [key])
    done = done_batches(s, "unpack", key)
    todo = [b for b in batches if b["BATCH_ID"] not in done]
    log(f"  {key}: {len(batches)} batches, {len(todo)} to unpack, {PARALLEL} at a time")
    # One ordered statement per batch. Tested 19-Nov-2026 on MEDIUM: 3 statements at once took 157-262 s each
    # (alone ~40 s), and dropping ORDER BY (no sort spill) gave the same ~40 s; so the default stays 1.
    jobs = [int(b["BATCH_ID"]) for b in todo]
    info = {int(b["BATCH_ID"]): b for b in todo}
    big_files(s, key, stage, jobs)
    started = {}
    cur, running, k = s.connection.cursor(), {}, 0
    while jobs or running:
        while jobs and len(running) < PARALLEL:
            job = jobs.pop(0)
            cur.execute_async(copy_sql(stage, key, job))
            running[cur.sfqid] = (job, 1)
            started.setdefault(job, time.time())
        time.sleep(2)
        for qid, (job, attempt) in list(running.items()):
            if s.connection.is_still_running(s.connection.get_query_status(qid)):
                continue
            del running[qid]
            try:
                s.connection.get_query_status_throw_if_error(qid)
            except Exception as e:
                # COPY FILES overwrites, so a failed statement is simply run again. Internal error 300005 was
                # seen on 18- and 19-Nov-2026 on ~6 GB batches; the same batch passed on the next try.
                if attempt == COPY_TRIES or "SHA-256" in str(e) or "expected part" in str(e):
                    raise
                log(f"    batch {job} attempt {attempt} failed, retrying: {str(e)[:160]}")
                cur.execute_async(copy_sql(stage, key, job))
                running[cur.sfqid] = (job, attempt + 1)
                continue
            b, sec = info[job], time.time() - started[job]
            mark_done(s, "unpack", key, job, b["N"], b["B"], sec)
            k += 1
            log(f"    [{k}/{len(todo)}] batch {job}: {b['N']} files, {b['B'] / 1e9:.2f} GB, {sec:.0f} s")
    cur.close()
    verify_stage_v2(s, key, stage, verify)


def copy_sql(stage, key, batch):
    """Filter in a subquery: the UDTF must see every row of a file, ordered by PART_NO (meta row -1 first)."""
    return f"""COPY FILES INTO {stage} FROM (
        SELECT t.F, t.PATH FROM (SELECT * FROM {V2.blobs} WHERE STAGE_KEY = {lit(key)} AND BATCH_ID = {batch}
                                   AND FILE_SIZE <= {COPY_FILES_MAX}) b,
             TABLE({PACK_DB}.CORE.BINARY_TO_FILE(b.PATH, b.PART_NO, b.TOTAL_PARTS, b.FILE_SIZE, b.CODEC, b.RAW_LEN,
                                                 b.SHA256, b.DATA) OVER (PARTITION BY b.PATH ORDER BY b.PART_NO)) t)"""


def big_files(s, key, stage, batches):
    """Files over the COPY FILES limit, for the batches still to do: rebuilt where this script runs, one file at a time,
    each by BIG_THREADS parallel part-range fetches written at their offsets; then size + SHA-256 check and PUT.
    Run unpack with --submit for these. 20-Nov-2026 test (14 GB, ML job): 477 s with 8 threads vs 697 s single stream;
    a laptop ran ~19 MB/s and a stored procedure cannot do it (/tmp too small)."""
    if not batches:
        return
    ids = ",".join(str(b) for b in batches)
    big = [r["REL_PATH"] for r in run(s, f"SELECT REL_PATH FROM {V2.files} WHERE STAGE_KEY = ? AND SIZE > ? "
                                          f"AND BATCH_ID IN ({ids}) ORDER BY SIZE DESC", [key, COPY_FILES_MAX])]
    if not big:
        return
    log(f"  {key}: {len(big)} files over 5 GB, {BIG_THREADS} fetch threads each")
    for path in big:
        t = time.time()
        with tempfile.TemporaryDirectory() as tmp:
            local = os.path.join(tmp, os.path.basename(path))
            fetch_parallel(s, V2.blobs, key, path, local)
            t_put = time.time()
            sub = os.path.dirname(path)
            s.file.put(local, f"{stage}/{sub}".rstrip("/") + "/", auto_compress=False, overwrite=True, parallel=16)
        log(f"    {path}: {time.time() - t:.0f} s (PUT {time.time() - t_put:.0f} s)")


def fetch_parallel(s, blobs, key, path, out):
    """Rebuild one file from its parts with BIG_THREADS cursors, each fetching a PART_NO range and writing at
    PART_NO * PART. Then checks size and SHA-256 against the meta row (PART_NO = -1)."""
    import hashlib
    from concurrent.futures import ThreadPoolExecutor
    meta = run(s, f"SELECT TOTAL_PARTS, FILE_SIZE, SHA256 FROM {blobs} WHERE STAGE_KEY = ? AND PATH = ? AND PART_NO = -1",
               [key, path])[0]
    total, size, expect = int(meta["TOTAL_PARTS"]), int(meta["FILE_SIZE"]), meta["SHA256"]
    with open(out, "wb") as f:
        f.truncate(size)

    def fetch(lo, hi):
        zd, n, nbytes = None, 0, 0
        cur = s.connection.cursor()
        try:  # the job connection uses qmark binds
            cur.execute(f"SELECT PART_NO, CODEC, RAW_LEN, DATA FROM {blobs} WHERE STAGE_KEY = ? AND PATH = ? "
                        "AND PART_NO >= ? AND PART_NO < ?", (key, path, lo, hi))
            with open(out, "r+b") as f:
                for part_no, codec, raw_len, data in cur:
                    if codec == "zstd":
                        if zd is None:
                            import zstandard
                            zd = zstandard.ZstdDecompressor()
                        data = zd.decompress(data, max_output_size=int(raw_len))
                    data = data or b""
                    if len(data) != int(raw_len):
                        raise RuntimeError(f"{path}: part {part_no} is {len(data)} bytes, expected {raw_len}")
                    f.seek(part_no * PART)
                    f.write(data)
                    n += 1
                    nbytes += len(data)
        finally:
            cur.close()
        return n, nbytes

    step = -(-total // BIG_THREADS)
    with ThreadPoolExecutor(BIG_THREADS) as pool:
        got = [x.result() for x in [pool.submit(fetch, lo, min(lo + step, total)) for lo in range(0, total, step)]]
    parts, nbytes = sum(g[0] for g in got), sum(g[1] for g in got)
    h = hashlib.sha256()
    with open(out, "rb") as f:
        while True:
            b = f.read(64 * 1024 * 1024)
            if not b:
                break
            h.update(b)
    if parts != total or nbytes != size or h.hexdigest() != expect:
        raise RuntimeError(f"{path}: rebuilt {parts}/{total} parts, {nbytes}/{size} bytes, SHA-256 {h.hexdigest()}; "
                           f"source {expect}")


def verify_stage_v2(s, key, stage, verify):
    """size: every packed file is on the stage with the same size. full: also re-read each file and compare the
    SHA-256 with the source (reads all bytes again)."""
    qid = list_query_id(s, stage)
    bad = run(s, f"""SELECT COUNT(*) N FROM {V2.files} f LEFT JOIN
        (SELECT SUBSTR("name", POSITION('/' IN "name") + 1) REL, "size" SZ FROM TABLE(RESULT_SCAN('{qid}'))) l
        ON l.REL = f.REL_PATH WHERE f.STAGE_KEY = ? AND (l.SZ IS NULL OR l.SZ != f.SIZE)""", [key])[0]["N"]
    if bad:
        raise RuntimeError(f"{key}: {bad} files missing or with a wrong size on the stage")
    if verify == "full":
        s.sql(HASH_UDTF).collect()
        bad = run(s, f"""SELECT COUNT(*) N FROM
            (SELECT REL_PATH, SHA256, MOD(ABS(HASH(REL_PATH)), 64) BK FROM {V2.files} WHERE STAGE_KEY = ?) f,
            TABLE({PACK_DB}.CORE.FILE_SHA256(BUILD_SCOPED_FILE_URL({stage}, f.REL_PATH), f.REL_PATH)
                  OVER (PARTITION BY f.BK)) h
            WHERE h.PATH = f.REL_PATH AND h.SHA256 != f.SHA256""", [key])[0]["N"]
        if bad:
            raise RuntimeError(f"{key}: {bad} files have a SHA-256 that differs from the source")
    log(f"  {key}: verified ({verify})")


def restore_images(s, manifest):
    """SPCS images (UNTESTED): rebuild each docker save tar from the pack, docker load, check the image ID, tag for
    the repository in this account and push. Needs Docker and a PAT in MIG_TGT_PAT."""
    user = run(s, "SELECT CURRENT_USER() U")[0]["U"]
    errors, logged = {}, set()
    with tempfile.TemporaryDirectory() as tmp:
        for o in [o for o in manifest["objects"] if o["method"] == "image"]:
            repo = fqn(o["db"], o["schema"], o["name"])
            run(s, f"CREATE IMAGE REPOSITORY IF NOT EXISTS {repo}")
            url = run(s, f"SHOW IMAGE REPOSITORIES LIKE {lit(o['name'])} IN SCHEMA {fqn(o['db'], o['schema'])}")[0] \
                .as_dict()["repository_url"]
            host = url.split("/", 1)[0]
            for img in [i for i in o.get("images", []) if i.get("tar")]:
                ref = f"{img['image']}:{img['tag']}"
                try:
                    if host not in logged:
                        docker_login(host, user, "MIG_TGT_PAT")
                        logged.add(host)
                    local = os.path.join(tmp, "image.tar")
                    blob_to_local(s, V2.blobs, IMAGE_KEY, img["tar"], local)
                    docker("load", "-i", local)
                    os.remove(local)
                    src_ref = f"{o['url']}/{ref}"
                    got = docker("image", "inspect", "--format", "{{.Id}}", src_ref)
                    if got != img["image_id"]:
                        raise RuntimeError(f"loaded image ID {got} differs from the source {img['image_id']}")
                    docker("tag", src_ref, f"{url}/{ref}")
                    docker("push", f"{url}/{ref}")
                    log(f"  image {url}/{ref} pushed")
                except Exception as e:
                    errors[f"IMAGE {o['db']}.{o['schema']}.{o['name']}/{ref}"] = str(e)[:200]
    return errors


def create_stage(s, o, ddl, skip_files, verify="size"):
    run(s, ddl)
    if not skip_files and o.get("totals"):
        unpack_stage_v2(s, o, verify)
        return
    if skip_files or not o.get("files"):
        return
    stage = f"@{fqn(o['db'], o['schema'], o['name'])}"
    put_files(s, f"files/{o['db']}/{o['schema']}/{o['name']}", stage, o["files"])
    listed = {r["name"].split("/", 1)[1]: int(r["size"]) for r in run(s, f"LIST {stage}") if "/" in r["name"]}
    bad = [f["path"] for f in o["files"] if listed.get(f["path"]) != f["size"]]
    if bad:
        raise RuntimeError(f"stage size check failed for {bad[:5]}")
    log(f"  {len(o['files'])} files unpacked to {stage}")


def create_streamlit(s, o, ddl):
    """Upload the live files to an own source stage and point FROM at it; the source stage may not exist here."""
    stage = fqn(o["db"], o["schema"], f"{o['name']}_MIG_SRC")
    run(s, f"CREATE STAGE IF NOT EXISTS {stage} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE') DIRECTORY = (ENABLE = TRUE)")
    put_files(s, f"streamlit/{o['db']}/{o['schema']}/{o['name']}", f"@{stage}", o.get("files", []))
    ddl = re.sub(r"(?i)\bfrom\s+'[^']*'", f"from '@{stage}'", ddl, count=1)
    run(s, ddl)


def create_one(s, o, ddl, skip_files, verify):
    if o["type"] == "TABLE":
        create_table(s, o, ddl)
    elif o["type"] == "STAGE":
        create_stage(s, o, ddl, skip_files, verify)
    elif o["type"] == "STREAMLIT":
        create_streamlit(s, o, ddl)
    else:
        run(s, ddl)
    if o["type"] in ("TASK", "ALERT"):  # never start schedules in a copy
        run(s, f"ALTER {o['type']} {fqn(o['db'], o['schema'], o['name'])} SUSPEND")


def create_pools(s, manifest, choice):
    """Same compute pools as the source (family, nodes, auto-suspend), created suspended. Existing pools stay as
    they are. A family that this account cannot use (trial quota, region) is reported, not fatal."""
    pools = manifest.get("compute_pools", [])
    if choice.upper() == "NONE":
        return {}
    if choice.upper() != "ALL":
        wanted = {p.strip().upper() for p in choice.split(",") if p.strip()}
        unknown = wanted - {p["name"] for p in pools}
        if unknown:
            die(f"--pools {sorted(unknown)} not in the source manifest: {[p['name'] for p in pools]}")
        pools = [p for p in pools if p["name"] in wanted]
    errors = {}
    for p in pools:
        try:
            run(s, f"CREATE COMPUTE POOL IF NOT EXISTS {q(p['name'])} MIN_NODES = {p['min_nodes']} "
                   f"MAX_NODES = {p['max_nodes']} INSTANCE_FAMILY = {p['family']} "
                   f"AUTO_SUSPEND_SECS = {p['auto_suspend_secs']} AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE")
            log(f"compute pool {p['name']} ({p['family']}, {p['min_nodes']}-{p['max_nodes']} nodes) ready")
        except Exception as e:
            errors[f"COMPUTE_POOL {p['name']} ({p['family']})"] = str(e)[:200]
    return errors


def create_all(s, manifest, skip_files, verify):
    todo = [o for o in manifest["objects"] if o["method"] not in ("manual", "image")]
    todo.sort(key=lambda o: (o["type"] != "SCHEMA", TYPE_ORDER.index(o["type"]) if o["type"] in TYPE_ORDER else 99))
    errors = {}
    for p in range(1, MAX_PASSES + 1):
        left = []
        for o in todo:
            key = f"{o['type']} {o['db']}.{o['schema']}.{o['name']}{o.get('signature', '')}"
            try:
                create_one(s, o, ddl_of(s, o), skip_files, verify)
                errors.pop(key, None)
            except Exception as e:
                errors[key] = str(e)[:200]
                left.append(o)
        log(f"pass {p}: {len(todo) - len(left)} created, {len(left)} left")
        if not left or len(left) == len(todo):
            break
        todo = left
    return errors


def relay(s, manifest, next_account, tables=(("CORE", "CHUNKS"),)):
    """Same share names and layout as the source, so the next hop runs the same command."""
    def share(name, db, schemas, tables):
        run(s, f"CREATE SHARE IF NOT EXISTS {name}")
        run(s, f"GRANT USAGE ON DATABASE {fqn(db)} TO SHARE {name}")
        for sc in schemas:
            run(s, f"GRANT USAGE ON SCHEMA {fqn(db, sc)} TO SHARE {name}")
        for sc, t in tables:
            run(s, f"GRANT SELECT ON TABLE {fqn(db, sc, t)} TO SHARE {name}")
        if next_account:
            try:
                run(s, f"ALTER SHARE {name} ADD ACCOUNTS = {next_account}")
            except Exception as e:
                region = run(s, "SELECT CURRENT_REGION() R")[0]["R"]
                die(f"cannot add {next_account} to {name}: {e}\nUse ORG.ACCOUNT; a direct share only reaches {region}.")
    for db in manifest["databases"]:
        objs = [o for o in manifest["objects"] if o["db"] == db]
        share(share_name(db), db, sorted({o["schema"] for o in objs}),
              [(o["schema"], o["name"]) for o in objs if o["method"] == "data"])
    share(PACK_SHARE, PACK_DB, ["CORE"], list(tables))
    me = run(s, "SELECT CURRENT_ORGANIZATION_NAME() O, CURRENT_ACCOUNT_NAME() A")[0]
    log(f"relay shares ready{' for ' + next_account if next_account else ''}; next hop: --source {me['O']}.{me['A']}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True, help="ORG.ACCT that shares MIG_PACK with this account")
    ap.add_argument("--next-account", default="")
    ap.add_argument("--connection", default="")
    ap.add_argument("--warehouse", default="COMPUTE_WH")
    ap.add_argument("--skip-files", action="store_true", help="recreate objects but do not unpack stage files")
    ap.add_argument("--size", default="", help="run on own warehouse MIGRATION_WH of this size, e.g. XLARGE")
    ap.add_argument("--parallel", type=int, default=1, help="COPY FILES statements at once (default 1)")
    ap.add_argument("--verify", default="size", choices=["size", "full"],
                    help="size: LIST sizes (SHA-256 is always checked while rebuilding); full: re-read and hash")
    ap.add_argument("--images", default="ALL", choices=["ALL", "NONE"],
                    help="restore packed SPCS images (needs Docker and MIG_TGT_PAT); ignored when none were packed")
    ap.add_argument("--force", action="store_true", help="write into databases that already exist")
    ap.add_argument("--pools", default="ALL", help="compute pools to create from the source: ALL, NONE, or NAME1,NAME2")
    ap.add_argument("--submit", action="store_true", help="run inside Snowflake as an ML job")
    ap.add_argument("--pool", default="SYSTEM_COMPUTE_POOL_CPU")
    a = ap.parse_args()
    global PARALLEL
    PARALLEL = max(1, a.parallel)
    s = get_session(a.connection, a.warehouse)
    if a.submit:
        submit(s, "unpack.py", job_args(sys.argv[1:]), a.pool)
        return
    if a.size:
        use_size(s, a.size)
    manifest = mount(s, a.source)
    v2 = manifest.get("format", 1) >= 2
    images = v2 and manifest.get("images_packed") and a.images == "ALL"  # docker() stops inside --submit jobs
    log(f"manifest from {manifest['source']}: databases {manifest['databases']}, {len(manifest['objects'])} objects")
    missing_wh = [w for w in manifest["account_objects_needed"]["warehouses"]
                  if not run(s, f"SHOW WAREHOUSES LIKE '{w.replace(chr(39), '')}'")]
    if missing_wh:
        log(f"WARNING: warehouses missing here, objects that use them may fail: {missing_wh}")
    if v2:
        copy_pack_v2(s, manifest, bool(a.next_account))
    else:
        copy_pack(s, manifest)
    check_target_dbs(s, manifest, a.force)
    errors = create_pools(s, manifest, a.pools)
    errors.update(create_all(s, manifest, a.skip_files, a.verify))
    if images:
        errors.update(restore_images(s, manifest))
    relay(s, manifest, a.next_account,
          [("CORE", "CHUNKS"), ("CORE", "BLOBS"), ("CORE", "FILES")] if v2 else [("CORE", "CHUNKS")])
    for o in manifest["objects"]:
        if o["method"] == "manual":
            log(f"MANUAL {o['type']} {o['db']}.{o['schema']}.{o['name']}: {o['reason']}")
    for k, v in errors.items():
        log(f"FAILED {k}: {v}")
    log("unpack done" + (f" with {len(errors)} failures" if errors else ""))
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
