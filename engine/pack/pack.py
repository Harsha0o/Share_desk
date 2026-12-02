"""Source account, run once: pack DDL into MIGRATION_PACK.CORE.CHUNKS and stage files into MIGRATION_PACK.CORE.BLOBS
(pack format 2), then share the tables (one share per database) and the pack (share MIG_PACK) with the next account.
Stage files are read and turned into BINARY rows inside the warehouse by a Python UDTF, in batches. Every batch is one
transaction and is logged in MIGRATION_PACK.CORE.PROGRESS, so a re-run continues after the last done batch.

usage: python pack.py --databases DB1,DB2 [--next-account ORG.ACCT] [--connection NAME] [--warehouse WH]
                      [--size MEDIUM] [--codec zstd|raw] [--images NONE|ALL|DB.SCHEMA.REPO,...] [--skip-files]
                      [--submit --pool SYSTEM_COMPUTE_POOL_CPU]"""
import argparse, json, os, sys, tempfile, time

from common import (BATCH_BYTES, BATCH_FILES, BLOBS, BUCKETS, FILES, IMAGE_KEY, IMAGE_STAGE, PACK_DB, PACK_GROUP_BYTES,
                    PACK_GROUP_FILES, PACK_SHARE,
                    PACK_UDTF, docker, docker_login, done_batches, die, ensure_pack_table,
                    ensure_v2_tables, fqn, get_session, job_args, list_query_id, log, mark_done, put_bytes,
                    put_stream, run, share_name, submit, use_size)
from inventory import build_manifest, summary


def ddl_path(o):
    return f"ddl/{o['db']}/{o['schema']}/{o['type']}/{o['name']}{o.get('signature', '')}.sql"


def stage_ddl(o):
    comment = o["comment"].replace("'", "''")
    return (f"CREATE STAGE IF NOT EXISTS {fqn(o['db'], o['schema'], o['name'])} "
            f"ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE') DIRECTORY = (ENABLE = {str(o['directory']).upper()}) "
            f"COMMENT = '{comment}'")


def object_ddl(s, o):
    if o["type"] == "SCHEMA":
        return f"CREATE SCHEMA IF NOT EXISTS {fqn(o['db'], o['schema'])}"
    if o["type"] == "STAGE":
        return stage_ddl(o)
    name = f"{fqn(o['db'], o['schema'], o['name'])}{o.get('signature', '')}"
    return run(s, "SELECT GET_DDL(?, ?, TRUE) D", [o["ddl_type"], name])[0]["D"]


def pack_ddl(s, objects):
    failed = []
    for o in objects:
        if o["method"] not in ("ddl", "data", "files"):
            continue
        try:
            put_bytes(s, ddl_path(o), object_ddl(s, o).encode("utf-8"))
        except Exception as e:
            failed.append(f"{o['type']} {o['db']}.{o['schema']}.{o['name']}: {str(e)[:150]}")
    log(f"DDL packed for {sum(o['method'] in ('ddl', 'data', 'files') for o in objects) - len(failed)} objects")
    return failed


def stage_key(o):
    return f"{o['db']}.{o['schema']}.{o['name']}"


def list_files(s, key, kind, stage_ref, expect):
    """FILES rows for one stage, from LIST on the server. Kept when the count and bytes still match, else rebuilt
    (and the parts of that stage are packed again)."""
    have = run(s, f"SELECT COUNT(*) N, COALESCE(SUM(SIZE), 0) B FROM {FILES} WHERE STAGE_KEY = ?", [key])[0]
    if expect and int(have["N"]) == expect["count"] and int(have["B"]) == expect["bytes"]:
        return
    for t in (FILES, BLOBS):
        run(s, f"DELETE FROM {t} WHERE STAGE_KEY = ?", [key])
    run(s, f"DELETE FROM {PACK_DB}.CORE.PROGRESS WHERE STAGE_KEY = ?", [key])
    qid = list_query_id(s, stage_ref)
    # Batch = the higher of the byte batch and the file-count batch; both only grow with the row order.
    run(s, f"""INSERT INTO {FILES} (STAGE_KEY, KIND, REL_PATH, SIZE, BATCH_ID, BUCKET)
        SELECT ?, ?, REL, SZ, GREATEST(FLOOR((CUM - SZ) / {BATCH_BYTES}), FLOOR((RN - 1) / {BATCH_FILES})),
               MOD(RN, {BUCKETS})
        FROM (SELECT SUBSTR("name", POSITION('/' IN "name") + 1) REL, "size" SZ,
                     ROW_NUMBER() OVER (ORDER BY "name") RN,
                     SUM("size") OVER (ORDER BY "name" ROWS UNBOUNDED PRECEDING) CUM
              FROM TABLE(RESULT_SCAN('{qid}')))""", [key, kind])


def pack_stage(s, key, kind, stage_ref, codec, expect=None):
    list_files(s, key, kind, stage_ref, expect)
    batches = run(s, f"SELECT BATCH_ID, COUNT(*) N, SUM(SIZE) B FROM {FILES} WHERE STAGE_KEY = ? "
                     "GROUP BY BATCH_ID ORDER BY BATCH_ID", [key])
    done = done_batches(s, "pack", key)
    todo = [b for b in batches if b["BATCH_ID"] not in done]
    groups, cur = [], []  # many batches per INSERT keeps every warehouse slot busy
    for b in todo:
        if cur and (sum(x["B"] for x in cur) + b["B"] > PACK_GROUP_BYTES
                    or sum(x["N"] for x in cur) + b["N"] > PACK_GROUP_FILES):
            groups.append(cur)
            cur = []
        cur.append(b)
    if cur:
        groups.append(cur)
    log(f"{key}: {sum(b['N'] for b in batches)} files in {len(batches)} batches, {len(todo)} to pack "
        f"in {len(groups)} statements")
    for i, g in enumerate(groups, 1):
        start, ids = time.time(), [int(b["BATCH_ID"]) for b in g]
        n, nbytes = sum(b["N"] for b in g), sum(b["B"] for b in g)
        id_list = ",".join(str(x) for x in ids)
        run(s, "BEGIN")
        try:
            run(s, f"DELETE FROM {BLOBS} WHERE STAGE_KEY = ? AND BATCH_ID IN ({id_list})", [key])
            run(s, f"""INSERT INTO {BLOBS} (STAGE_KEY, BATCH_ID, PATH, PART_NO, TOTAL_PARTS, FILE_SIZE, CODEC,
                                            RAW_LEN, SHA256, DATA)
                SELECT ?, t.BATCH_ID, t.PATH, t.PART_NO, t.TOTAL_PARTS, t.FILE_SIZE, t.CODEC, t.RAW_LEN, t.SHA256,
                       t.DATA
                FROM (SELECT REL_PATH, SIZE, BUCKET, BATCH_ID FROM {FILES}
                      WHERE STAGE_KEY = ? AND BATCH_ID IN ({id_list})) f,
                     TABLE({PACK_DB}.CORE.FILE_TO_BINARY(BUILD_SCOPED_FILE_URL({stage_ref}, f.REL_PATH),
                                                         f.REL_PATH, f.SIZE, ?, f.BATCH_ID)
                           OVER (PARTITION BY f.BUCKET)) t""", [key, key, codec])
            sec = time.time() - start
            for b in g:
                mark_done(s, "pack", key, b["BATCH_ID"], b["N"], b["B"], sec * b["B"] / max(nbytes, 1))
            run(s, "COMMIT")
        except Exception:
            run(s, "ROLLBACK")
            raise
        sec = time.time() - start
        log(f"  [{i}/{len(groups)}] batches {ids[0]}-{ids[-1]}: {n} files, {nbytes / 1e9:.2f} GB, "
            f"{sec:.0f} s ({nbytes / 1e6 / max(sec, 0.001):.0f} MB/s)")
    run(s, f"""UPDATE {FILES} f SET SHA256 = b.SHA256 FROM {BLOBS} b
        WHERE b.PART_NO = -1 AND b.STAGE_KEY = f.STAGE_KEY AND b.PATH = f.REL_PATH AND f.STAGE_KEY = ?""", [key])
    bad = run(s, f"SELECT COUNT(*) N FROM {FILES} WHERE STAGE_KEY = ? AND SHA256 IS NULL", [key])[0]["N"]
    if bad:
        die(f"{key}: {bad} files have no packed SHA-256; run pack again")


def pack_stage_files(s, objects, codec, only=None):
    s.sql(PACK_UDTF).collect()
    for o in objects:
        if o["method"] == "files" and (not only or stage_key(o).upper() in only):
            ref = f"@{fqn(o['db'], o['schema'], o['name'])}"
            try:
                pack_stage(s, stage_key(o), "STAGE", ref, codec, o.get("totals"))
            except Exception as e:
                if "expected" not in str(e) or "read" not in str(e):
                    raise
                # Client-side encrypted stage: LIST pads sizes to 16 bytes, so FILE_TO_BINARY reads fewer bytes
                # than listed (seen on H3, 23-Nov-2026). A server-side copy into an SSE stage has true sizes.
                sse = fqn(o["db"], o["schema"], o["name"] + "_MIG_SSE")
                log(f"{stage_key(o)}: client-side encrypted, packing from SSE copy {sse}")
                run(s, f"CREATE OR REPLACE STAGE {sse} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')")
                run(s, f"COPY FILES INTO @{sse} FROM {ref}")
                try:
                    pack_stage(s, stage_key(o), "STAGE", f"@{sse}", codec, None)
                finally:
                    run(s, f"DROP STAGE IF EXISTS {sse}")


def packed_totals(s, key):
    """Count/bytes/max of what FILES holds for a stage (used for stages this run did not pack)."""
    r = run(s, f"SELECT COUNT(*) N, COALESCE(SUM(SIZE), 0) B, COALESCE(MAX(SIZE), 0) M, COUNT_IF(SHA256 IS NULL) X "
               f"FROM {FILES} WHERE STAGE_KEY = ?", [key])[0]
    return {"count": int(r["N"]), "bytes": int(r["B"]), "max": int(r["M"])} if r["N"] and not r["X"] else None


def pack_streamlit(s, objects):
    """Live Streamlit files: few and small, so they stay on the v1 client path into CHUNKS."""
    todo = [(o, f) for o in objects if o["type"] == "STREAMLIT" for f in o.get("files", [])]
    with tempfile.TemporaryDirectory() as tmp:
        for i, (o, f) in enumerate(todo, 1):
            path = f"streamlit/{o['db']}/{o['schema']}/{o['name']}/{f['path']}"
            src = f"snow://streamlit/{o['db']}.{o['schema']}.{o['name']}/versions/live/{f['path']}"
            local_dir = os.path.join(tmp, str(i))
            os.makedirs(local_dir)
            s.file.get(f"'{src}'", local_dir)
            local = os.path.join(local_dir, os.path.basename(path))
            f["size"] = os.path.getsize(local)  # LIST on snow://streamlit/... reports a different size than GET
            with open(local, "rb") as fh:
                put_stream(s, path, fh, f["size"])
            os.remove(local)
    if todo:
        log(f"{len(todo)} Streamlit files packed")


def image_tar(o, img):
    return f"{o['db']}/{o['schema']}/{o['name']}/{img['image']}/{img['tag']}.tar"


def pack_images(s, objects, choice, codec):
    """SPCS images (UNTESTED): docker pull + save to a tar, PUT the tar to the IMAGES stage, then pack it like
    stage files. Needs Docker and a PAT in MIG_SRC_PAT."""
    want = {c.strip().upper() for c in choice.split(",") if c.strip()}
    repos = [o for o in objects if o["method"] == "image" and ("ALL" in want or stage_key(o).upper() in want)]
    missing = want - {"ALL"} - {stage_key(o).upper() for o in repos}
    if missing:
        die(f"--images: repositories not found: {sorted(missing)}")
    user = run(s, "SELECT CURRENT_USER() U")[0]["U"]
    logged = set()
    with tempfile.TemporaryDirectory() as tmp:
        for o in repos:
            host = o["url"].split("/", 1)[0]
            if host not in logged:
                docker_login(host, user, "MIG_SRC_PAT")
                logged.add(host)
            for img in o["images"]:
                ref = f"{o['url']}/{img['image']}:{img['tag']}"
                tar = image_tar(o, img)
                local = os.path.join(tmp, os.path.basename(tar))
                docker("pull", ref)
                img["image_id"] = docker("image", "inspect", "--format", "{{.Id}}", ref)
                docker("save", "-o", local, ref)
                s.file.put(local, f"@{IMAGE_STAGE}/{os.path.dirname(tar)}/", auto_compress=False, overwrite=True)
                os.remove(local)
                img["tar"] = tar
                log(f"  image {ref} saved ({img['image_id'][:19]})")
    s.sql(PACK_UDTF).collect()
    pack_stage(s, IMAGE_KEY, "IMAGE", f"@{IMAGE_STAGE}", codec)


def share(s, name, db, schemas, tables, next_account):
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
    log(f"share {name}: {len(tables)} tables" + (f", shared with {next_account}" if next_account else ""))


def share_all(s, manifest, next_account):
    for db in manifest["databases"]:
        objs = [o for o in manifest["objects"] if o["db"] == db]
        share(s, share_name(db), db, sorted({o["schema"] for o in objs}),
              [(o["schema"], o["name"]) for o in objs if o["method"] == "data"], next_account)
    share(s, PACK_SHARE, PACK_DB, ["CORE"], [("CORE", "CHUNKS"), ("CORE", "BLOBS"), ("CORE", "FILES")], next_account)


def run_pack(s, dbs, next_account="", size="", codec="zstd", images="NONE", skip_files=False, only=None):
    """Pack and share. next_account may list several accounts: 'ORG.A1, ORG.A2'. only: stage keys DB.SCHEMA.STAGE
    to pack; the other stages keep their packed files, and the manifest records what FILES really holds for
    them (so a stage packed outside this run, or changed after its pack, still matches). Returns DDL failures."""
    only = {x.strip().upper() for x in (only or []) if x.strip()}
    with_images = images.strip().upper() not in ("", "NONE")
    if size:
        use_size(s, size)
    dbs = [d.strip().upper() for d in dbs if d.strip()]
    if PACK_DB in dbs:
        die(f"{PACK_DB} is the transport database; do not migrate it")
    manifest = build_manifest(s, dbs)
    print(summary(manifest))
    ensure_pack_table(s)
    ensure_v2_tables(s)
    failed = pack_ddl(s, manifest["objects"])
    if not skip_files:
        pack_stage_files(s, manifest["objects"], codec, only)
        if not only:
            pack_streamlit(s, manifest["objects"])
    for o in manifest["objects"]:  # manifest merge: totals = what is packed
        if o["method"] == "files" and (skip_files or (only and stage_key(o).upper() not in only)):
            o["totals"] = packed_totals(s, stage_key(o)) or o.get("totals")
    if with_images:
        pack_images(s, manifest["objects"], images, codec)
    manifest["images_packed"] = with_images
    manifest["version"] = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    put_bytes(s, "manifest.json", json.dumps(manifest, default=str).encode("utf-8"))
    share_all(s, manifest, next_account)
    for f in failed:
        log(f"DDL FAILED {f}")
    log("pack done" + (f" with {len(failed)} DDL failures" if failed else ""))
    return failed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--databases", required=True)
    ap.add_argument("--next-account", default="", help="ORG.ACCT, or several: ORG.A1,ORG.A2")
    ap.add_argument("--connection", default="")
    ap.add_argument("--warehouse", default="COMPUTE_WH")
    ap.add_argument("--size", default="", help="run on own warehouse MIGRATION_WH of this size, e.g. MEDIUM, LARGE")
    ap.add_argument("--codec", default="zstd", choices=["zstd", "raw"], help="zstd saved 20%% on model files")
    ap.add_argument("--images", default="NONE", help="NONE, ALL or DB.SCHEMA.REPO,... (needs Docker, MIG_SRC_PAT)")
    ap.add_argument("--skip-files", action="store_true", help="pack DDL only (files already packed)")
    ap.add_argument("--only", default="", help="pack files of these stages only: DB.SCHEMA.STAGE,...")
    ap.add_argument("--submit", action="store_true", help="run inside Snowflake as an ML job")
    ap.add_argument("--pool", default="SYSTEM_COMPUTE_POOL_CPU")
    a = ap.parse_args()
    images = a.images.strip().upper() not in ("", "NONE")
    if a.submit and images:
        die("--images needs Docker on this machine; run it without --submit")
    s = get_session(a.connection, a.warehouse)
    if a.submit:
        submit(s, "pack.py", job_args(sys.argv[1:]), a.pool)
        return
    failed = run_pack(s, a.databases.split(","), a.next_account, a.size, a.codec, a.images, a.skip_files,
                      a.only.split(","))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
