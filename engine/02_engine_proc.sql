CREATE OR REPLACE PROCEDURE SHARE_ENGINE.CORE.ENGINE(ACTION VARCHAR, ARGS VARIANT)
RETURNS VARIANT LANGUAGE PYTHON RUNTIME_VERSION = '3.12'
PACKAGES = ('snowflake-snowpark-python', 'snowflake-ml-python') HANDLER = 'run'
COMMENT = 'share engine: status | catalog | db_objects | publish | remove | check_targets | bootstrap_sql | progress | cancel | mount | install | update_code'
EXECUTE AS CALLER
AS $$
# One entry point for the share engine. The Streamlit app only calls this procedure. Heavy work (pack, own copy,
# unpack) runs as an ML job inside THIS account; the procedure itself only reads state and changes shares.
import io, json, re

CORE = "SHARE_ENGINE.CORE"
PACK = "MIGRATION_PACK.CORE"
STAGE = "@SHARE_ENGINE.CORE.CODE_STAGE"
POOL = "SYSTEM_COMPUTE_POOL_CPU"
CODE_SHARE = "SHARE_ENGINE_CODE"
ACCT_RE = re.compile(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")
NAME_RE = re.compile(r"^[A-Za-z0-9_$]+$")
KEY_RE = re.compile(r"^[A-Za-z0-9_$]+\.[A-Za-z0-9_$]+\.[A-Za-z0-9_$]+$")
JOB_RE = re.compile(r"^[A-Za-z0-9_$]+(\.[A-Za-z0-9_$]+){0,2}$")
SIZES = {"XSMALL", "SMALL", "MEDIUM", "LARGE", "XLARGE", "XXLARGE"}
SCHEMA_RE = re.compile(r"^[A-Za-z0-9_$]+\.[A-Za-z0-9_$]+$")
# object types of the pack manifest (inventory.py); SCHEMA is always kept for the chosen schemas
TYPES = {"TABLE", "DYNAMIC_TABLE", "VIEW", "FUNCTION", "PROCEDURE", "STAGE", "SEQUENCE", "FILE_FORMAT", "TAG",
         "POLICY", "STREAM", "PIPE", "TASK", "ALERT", "SEMANTIC_VIEW", "STREAMLIT"}
SYSTEM_DBS = {"SNOWFLAKE", "SNOWFLAKE_SAMPLE_DATA", "MIGRATION_PACK", "SHARE_ENGINE", "SHARE_ENGINE_SRC"}
NO_DOCKER = "container images need Docker; the engine runs inside Snowflake, where Docker is not available"


def one(value, regex, what, default=""):
    """One optional identifier (warehouse, pool): '' when empty, else validated."""
    v = str(value or default).strip().upper()
    if v and not regex.match(v):
        raise ValueError(f"bad {what}: {v!r}")
    return v


def rows(s, sql, params=None):
    return [r.as_dict() for r in s.sql(sql, params=params).collect()]


def exists(s, sql):
    try:
        return bool(s.sql(sql).collect())
    except Exception:
        return False


def names(values, regex, what):
    out = []
    for v in values or []:
        v = str(v).strip().upper()
        if not regex.match(v):
            raise ValueError(f"bad {what}: {v!r}")
        out.append(v)
    return out


def me(s):
    r = rows(s, "SELECT CURRENT_ORGANIZATION_NAME() O, CURRENT_ACCOUNT_NAME() A, CURRENT_REGION() R, CURRENT_ROLE() RL")[0]
    return {"account": f"{r['O']}.{r['A']}", "region": r["R"], "role": r["RL"]}


def manifest(s):
    if not exists(s, "SHOW TABLES LIKE 'CHUNKS' IN SCHEMA MIGRATION_PACK.CORE"):
        return None
    data = b"".join(r["DATA"] for r in s.sql(f"SELECT DATA FROM {PACK}.CHUNKS WHERE PATH = 'manifest.json' "
                                             "ORDER BY PART_NO").collect())
    return json.loads(data) if data else None


def balance(s):
    try:
        r = rows(s, "SELECT DATE, FREE_USAGE_BALANCE + CAPACITY_BALANCE + ROLLOVER_BALANCE B, CURRENCY "
                    "FROM SNOWFLAKE.ORGANIZATION_USAGE.REMAINING_BALANCE_DAILY ORDER BY DATE DESC LIMIT 1")
        return {"date": str(r[0]["DATE"]), "amount": float(r[0]["B"]), "currency": r[0]["CURRENCY"]} if r else None
    except Exception as e:
        return {"error": str(e)[:160]}


def share_info(s, share, show_row=None):
    """Accounts of an outbound share. SHOW SHARES lists at most 3 names (then '... (N TOTAL)'); SHOW GRANTS OF
    SHARE lists only accounts that mounted it (seen 23-Nov-2026); REGISTRY adds what this engine sent."""
    to = str((show_row or {}).get("to") or "")
    m = re.search(r"\((\d+) TOTAL\)", to)
    listed = [x.strip() for x in re.sub(r",?\s*\.\.\..*$", "", to).split(",") if x.strip()]
    try:
        mounted = sorted({str(r.get("account") or "") for r in rows(s, f"SHOW GRANTS OF SHARE {share}")} - {""})
    except Exception:
        mounted = []
    try:
        sent = [r["ACCOUNT"] for r in rows(s, f"""SELECT ACCOUNT, MAX_BY(ACTION, AT) LAST FROM {CORE}.REGISTRY
                                                GROUP BY 1 HAVING LAST <> 'remove'""")]
    except Exception:
        sent = []
    known = sorted(set(listed) | set(mounted) | set(sent))
    return {"total": int(m.group(1)) if m else len(listed), "accounts": known, "mounted": mounted}


def share_targets(s, share):
    for r in rows(s, "SHOW SHARES"):
        if r["kind"] == "OUTBOUND" and r["name"] == share:
            return share_info(s, share, r)["accounts"]
    return []


def listed(s, key):
    """Count and bytes of a stage right now (LIST). Client-side encrypted stages report padded sizes."""
    db, sc, st = key.split(".")
    got = s.sql(f'LIST @"{db}"."{sc}"."{st}"').collect()
    return len(got), sum(int(r["size"]) for r in got)


def status(s, args):
    """Pack state per stage. check=True also LISTs every stage to find changes since the pack."""
    m = manifest(s)
    out = {"me": me(s), "balance": balance(s), "pack": None, "stages": [], "shares": {}}
    if exists(s, "SHOW TABLES LIKE 'FILES' IN SCHEMA MIGRATION_PACK.CORE"):
        have = {r["K"]: r for r in rows(s, f"SELECT STAGE_KEY K, COUNT(*) N, COALESCE(SUM(SIZE), 0) B, "
                                           f"COUNT_IF(SHA256 IS NULL) X FROM {PACK}.FILES GROUP BY 1")}
        # stored size reads every byte of BLOBS (100 s for 142 GB), so only on request
        stored = {r["K"]: r for r in rows(s, f"SELECT STAGE_KEY K, ROUND(SUM(LENGTH(DATA)) / 1e9, 2) GB, "
                                             f"ARRAY_AGG(DISTINCT CODEC) C FROM {PACK}.BLOBS WHERE PART_NO >= 0 GROUP BY 1")} \
            if (args or {}).get("stored") else {}
    else:
        have, stored = {}, {}
    planned = {}
    if m:
        out["pack"] = {"databases": m.get("databases"), "format": m.get("format", 1), "source": m.get("source"),
                       "version": m.get("version") or str((rows(s, f"SELECT MAX(ENDED_AT) T FROM {PACK}.PROGRESS "
                                                               "WHERE STEP = 'pack'") or [{"T": None}])[0]["T"])}
        planned = {f"{o['db']}.{o['schema']}.{o['name']}": o["totals"] for o in m["objects"] if o.get("totals")}
    dbs = set(names((args or {}).get("dbs"), NAME_RE, "database")) or None
    for key in sorted(set(planned) | set(have)):
        if dbs and key.split(".")[0] not in dbs:
            continue
        t, h = planned.get(key), have.get(key)
        if h and not h["X"] and (not t or (int(h["N"]) == t["count"] and int(h["B"]) == t["bytes"])):
            state = "complete" if t else "complete, not in manifest"
        elif h:
            state = "incomplete"
        else:
            state = "missing" if t and t["count"] else "empty"
        row = {"stage": key, "state": state, "files": int(h["N"]) if h else (t or {}).get("count", 0),
               "gb": round((int(h["B"]) if h else (t or {}).get("bytes", 0)) / 1e9, 2),
               "stored_gb": float(stored[key]["GB"]) if key in stored else 0.0,
               "codec": json.loads(stored[key]["C"]) if key in stored else []}
        if (args or {}).get("check") and (t or h):
            try:
                n, b = listed(s, key)
                row["now_files"], row["now_gb"] = n, round(b / 1e9, 2)
                if h and (n != int(h["N"]) or b != int(h["B"])):
                    row["state"] = "changed since pack"
            except Exception as e:
                row["now_error"] = str(e)[:160]
        out["stages"].append(row)
    for r in rows(s, "SHOW SHARES"):
        if r["kind"] == "OUTBOUND" and (r["name"].startswith("MIG_") or r["name"] == CODE_SHARE):
            out["shares"][r["name"]] = share_info(s, r["name"], r)
        elif r["kind"] == "INBOUND" and (r["name"].startswith("MIG_") or r["name"] == CODE_SHARE):
            out.setdefault("incoming", []).append({"share": r["name"], "from": r["owner_account"],
                                                   "mounted_as": r["database_name"] or None})
    return out


def catalog(s, args):
    """Send tab pickers: every database of this account (system and transport databases flagged), warehouses and
    compute pools for the job options."""
    dbs = []
    for r in rows(s, "SHOW DATABASES"):
        kind = str(r.get("kind") or "").upper()
        n = r["name"]
        dbs.append({"database": n, "kind": kind, "owner": r.get("owner"), "created": str(r.get("created_on")),
                    "comment": r.get("comment") or "",
                    "packable": kind == "STANDARD" and n not in SYSTEM_DBS and not n.startswith("MIG_SRC_")})
    whs = [{"warehouse": r["name"], "size": r.get("size"), "state": r.get("state")} for r in rows(s, "SHOW WAREHOUSES")]
    try:
        pools = [{"pool": r["name"], "family": r.get("instance_family"), "state": r.get("state")}
                 for r in rows(s, "SHOW COMPUTE POOLS")]
    except Exception:
        pools = []
    return {"databases": dbs, "warehouses": whs, "pools": pools}


def db_objects(s, args):
    """Schemas, stages and object counts of one database (what a pack of it would hold)."""
    db = names([args.get("db")], NAME_RE, "database")[0]
    schemas = [r["name"] for r in rows(s, f'SHOW SCHEMAS IN DATABASE "{db}"') if r["name"] != "INFORMATION_SCHEMA"]
    stages = [{"stage": f"{db}.{r['schema_name']}.{r['name']}", "type": r.get("type"),
               # SHOW STAGES type: INTERNAL NO CSE = server-side, INTERNAL = client-side (pack uses an SSE copy)
               "encryption": "external" if "EXTERNAL" in str(r.get("type")).upper()
               else "server-side" if "NO CSE" in str(r.get("type")).upper() else "client-side"}
              for r in rows(s, f'SHOW STAGES IN DATABASE "{db}"')]
    counts = {}
    for r in rows(s, f'SHOW TERSE OBJECTS IN DATABASE "{db}"'):
        if r.get("schema_name") != "INFORMATION_SCHEMA":
            k = (r["schema_name"], str(r.get("kind") or "").upper())
            counts[k] = counts.get(k, 0) + 1
    for what, kind in (("PROCEDURES", "PROCEDURE"), ("USER FUNCTIONS", "FUNCTION"), ("TASKS", "TASK"),
                       ("STREAMS", "STREAM"), ("PIPES", "PIPE"), ("STREAMLITS", "STREAMLIT")):
        try:
            for r in rows(s, f'SHOW {what} IN DATABASE "{db}"'):
                # built-ins come back with an empty schema_name
                if r.get("schema_name") not in (None, "", "INFORMATION_SCHEMA") \
                        and str(r.get("is_builtin") or "N").upper() != "Y":
                    k = (r["schema_name"], kind)
                    counts[k] = counts.get(k, 0) + 1
        except Exception:
            pass
    for st in stages:
        k = (st["stage"].split(".")[1], "STAGE")
        counts[k] = counts.get(k, 0) + 1
    return {"db": db, "schemas": schemas, "stages": stages,
            "objects": [{"schema": sc, "type": t, "count": n} for (sc, t), n in sorted(counts.items())]}


def stage_counts(s, args):
    """Files and GB per internal stage of one database right now (LIST), for the fleet compare and verify."""
    db = names([args.get("db")], NAME_RE, "database")[0]
    if not any(r["name"] == db for r in rows(s, f"SHOW DATABASES LIKE '{db}'")):
        return {"db": db, "exists": False, "stages": []}
    out = []
    for r in rows(s, f'SHOW STAGES IN DATABASE "{db}"'):
        if "EXTERNAL" in str(r.get("type") or "").upper():
            continue
        key = f"{db}.{r['schema_name']}.{r['name']}"
        try:
            n, b = listed(s, key)
            out.append({"stage": key, "files": n, "gb": round(b / 1e9, 2)})
        except Exception as e:
            out.append({"stage": key, "error": str(e)[:160]})
    return {"db": db, "exists": True, "stages": out}


def ensure_code_share(s):
    # an existing share is left as is: the app role has MANAGE SHARE TARGET only, not share ownership
    if any(r["kind"] == "OUTBOUND" and r["name"] == CODE_SHARE for r in rows(s, "SHOW SHARES")):
        return
    s.sql(f"CREATE SHARE IF NOT EXISTS {CODE_SHARE}").collect()
    for g in (f"GRANT USAGE ON DATABASE SHARE_ENGINE TO SHARE {CODE_SHARE}",
              f"GRANT USAGE ON SCHEMA {CORE} TO SHARE {CODE_SHARE}",
              f"GRANT SELECT ON TABLE {CORE}.CODE TO SHARE {CODE_SHARE}"):
        s.sql(g).collect()


def add_accounts(s, shares, targets):
    done, errors = [], []
    for share in shares:
        for t in targets:
            try:
                s.sql(f"ALTER SHARE {share} ADD ACCOUNTS = {t}").collect()
                done.append(f"{share} -> {t}")
            except Exception as e:
                errors.append(f"{share} -> {t}: {str(e).splitlines()[0][:200]}")
    return done, errors


def write_job_files(s, prefixes):
    """Copy the job's code rows from CODE to the stage; returns the job folder. Plain SQL unload (raw text, one
    file per row): put_stream from a procedure failed in Prolim5-us (open_stream SystemError, 23-Nov-2026)."""
    folder = f"{STAGE}/job_" + "_".join(p.strip("/") for p in prefixes)  # own folder per skill (both have common.py)
    n = 0
    for r in rows(s, f"SELECT NAME FROM {CORE}.CODE"):
        name = r["NAME"]
        if name == "engine_job.py" or any(name.startswith(p) for p in prefixes):
            if not re.match(r"^[A-Za-z0-9_./-]+$", name):
                raise ValueError(f"bad code name {name!r}")
            s.sql(f"COPY INTO {folder}/{name.split('/')[-1]} FROM (SELECT BODY FROM {CORE}.CODE WHERE NAME = '{name}') "
                  "FILE_FORMAT = (TYPE = CSV COMPRESSION = NONE FIELD_DELIMITER = NONE RECORD_DELIMITER = NONE "
                  "FIELD_OPTIONALLY_ENCLOSED_BY = NONE ESCAPE_UNENCLOSED_FIELD = NONE) "
                  "SINGLE = TRUE HEADER = FALSE OVERWRITE = TRUE MAX_FILE_SIZE = 50000000").collect()
            n += 1
    want = {r["N"].split("/")[-1]: int(r["B"]) for r in rows(s, f"SELECT NAME N, LENGTH(TO_BINARY(BODY, 'UTF-8')) B "
                                                                 f"FROM {CORE}.CODE")}
    for r in rows(s, f"LIST {folder}/"):
        f = r["name"].split("/")[-1]
        if f in want and int(r["size"]) != want[f]:
            raise RuntimeError(f"job file {f}: {r['size']} bytes written, {want[f]} expected")
    if not n:
        raise ValueError("SHARE_ENGINE.CORE.CODE is empty; load the code first")
    return folder


def start_job(s, prefixes, args, pool=""):
    from snowflake.ml import jobs
    folder = write_job_files(s, prefixes)
    # job registration needs a database; owner's-rights procedures (ENGINE_APP) do not allow USE, so pass it
    job = jobs.submit_from_stage(folder, pool or POOL, entrypoint=f"{folder}/engine_job.py", args=args,
                                 stage_name="SHARE_ENGINE.CORE.CODE_STAGE", database="SHARE_ENGINE", schema="CORE",
                                 session=s)
    return job.id


def publish(s, args):
    """Reuse the pack when it is complete and current (only ALTER SHARE); otherwise pack the missing or changed
    stages as an ML job in this account, which then adds the accounts itself."""
    dbs = names(args.get("dbs"), NAME_RE, "database")
    only = names(args.get("only"), KEY_RE, "stage")
    targets = names(args.get("targets"), ACCT_RE, "account (use ORG.ACCOUNT)")
    size = str(args.get("size") or "LARGE").upper()
    codec = str(args.get("codec") or "zstd").lower()
    warehouse = one(args.get("warehouse"), NAME_RE, "warehouse", "COMPUTE_WH")
    pool = one(args.get("pool"), NAME_RE, "compute pool")
    skip_files = bool(args.get("skip_files"))
    if str(args.get("images") or "NONE").upper() != "NONE":
        raise ValueError(NO_DOCKER)
    if not dbs or size not in SIZES or codec not in ("zstd", "raw"):
        raise ValueError("publish needs dbs, a valid size and codec zstd|raw")
    st = status(s, {"dbs": dbs, "check": True})
    scope = [x for x in st["stages"] if not only or x["stage"] in only]
    # reuse the pack: pack only what is missing/incomplete; a changed stage is packed only with update=true
    changed = [x["stage"] for x in scope if x["state"] == "changed since pack"]
    need = [x["stage"] for x in scope if x["state"] in ("missing", "incomplete")]
    if args.get("update"):
        need += changed
    if args.get("force"):  # app option "Pack again": run the pack job for the chosen stages (unchanged batches skip)
        need = sorted(set(need) | {x["stage"] for x in scope if x["files"]})
    me_ = st["me"]["account"]
    skipped = [t for t in targets if t == me_]  # an account cannot share to itself (Snowflake error 003516)
    targets = [t for t in targets if t != me_]
    version = (st["pack"] or {}).get("version")
    if need or not st["pack"] or skip_files:  # skip_files = refresh DDL + manifest only, files stay as packed
        argv = ["--action", "pack", "--dbs", ",".join(dbs), "--only", ",".join(only), "--targets", ",".join(targets),
                "--size", size, "--codec", codec, "--warehouse", warehouse]
        argv += ["--skip-files"] if skip_files else []
        job = start_job(s, ["pack/"], argv, pool)
        for t in targets:
            s.sql(f"INSERT INTO {CORE}.REGISTRY (ACCOUNT, ACTION, PACK_VERSION, DBS, STAGES, NOTE) "
                  "SELECT ?, 'send after pack', ?, PARSE_JSON(?), PARSE_JSON(?), ?",
                  params=[t, version, json.dumps(dbs), json.dumps(only or need), f"job {job}"]).collect()
        return {"packed": True, "job": job, "stages_to_pack": need, "changed_not_packed": [c for c in changed if c not in need],
                "skipped_self": skipped, "note": "pack job started; it adds the accounts when done"}
    ensure_code_share(s)
    done, errors = add_accounts(s, ["MIG_PACK"] + [f"MIG_{d}" for d in dbs] + [CODE_SHARE], targets)
    for t in targets:
        s.sql(f"INSERT INTO {CORE}.REGISTRY (ACCOUNT, ACTION, PACK_VERSION, DBS, STAGES, NOTE) "
              "SELECT ?, 'send', ?, PARSE_JSON(?), PARSE_JSON(?), ?",
              params=[t, version, json.dumps(dbs), json.dumps(only or [x["stage"] for x in scope]),
                      "; ".join(e for e in errors if t in e)[:1000] or "ok"]).collect()
    return {"packed": False, "source": me_, "pack_version": version, "added": done, "errors": errors,
            "changed_not_packed": changed, "skipped_self": skipped}


def remove(s, args):
    targets = names(args.get("targets"), ACCT_RE, "account")
    shares = [r["name"] for r in rows(s, "SHOW SHARES") if r["kind"] == "OUTBOUND"
              and (r["name"].startswith("MIG_") or r["name"] == CODE_SHARE)]
    done, errors = [], []
    for share in shares:
        for t in targets:
            if t not in share_targets(s, share):
                continue
            try:
                s.sql(f"ALTER SHARE {share} REMOVE ACCOUNTS = {t}").collect()
                done.append(f"{share} -x {t}")
            except Exception as e:
                errors.append(f"{share} -x {t}: {str(e)[:200]}")
    for t in targets:
        s.sql(f"INSERT INTO {CORE}.REGISTRY (ACCOUNT, ACTION, NOTE) SELECT ?, 'remove', ?",
              params=[t, "; ".join(done) or "not in any share"]).collect()
    return {"removed": done, "errors": errors}


def check_targets(s, args):
    """Format and current share membership. The region can only be checked by a login to the target."""
    pack = share_targets(s, "MIG_PACK")
    out = []
    for raw in args.get("targets") or []:
        t = str(raw).strip().upper()
        ok = bool(ACCT_RE.match(t))
        out.append({"account": t, "valid": ok, "already_in_MIG_PACK": ok and t in pack,
                    "note": "" if ok else "use ORG.ACCOUNT, e.g. FVTDDKT.GZB58494 (from app.snowflake.com/<org>/<account>)"})
    return out


def bootstrap_sql(s, args):
    """args.public_key: the app's key for this destination; adds the app role + service user to the block."""
    src = me(s)["account"]
    sql = BOOTSTRAP.replace("<SOURCE>", src).replace("<DQ>", "$" + "$")  # a literal pair would end this body
    pub = str(args.get("public_key") or "").strip()
    if pub:
        if not re.match(r"^[A-Za-z0-9+/=]{200,800}$", pub):
            raise ValueError("public_key must be the base64 body of an RSA public key")
        sql += APP_USER.replace("<PUBLIC_KEY>", pub)
    return {"source": src, "sql": sql}


APP_USER = """-- app login for this account (key pair, no password); the role may only call ENGINE_APP
CREATE ROLE IF NOT EXISTS SHARE_ENGINE_APP;
GRANT ROLE SHARE_ENGINE_APP TO ROLE ACCOUNTADMIN;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE SHARE_ENGINE_APP;
GRANT USAGE ON DATABASE SHARE_ENGINE TO ROLE SHARE_ENGINE_APP;
GRANT USAGE ON SCHEMA SHARE_ENGINE.CORE TO ROLE SHARE_ENGINE_APP;
GRANT USAGE ON PROCEDURE SHARE_ENGINE.CORE.ENGINE_APP(VARCHAR, VARIANT) TO ROLE SHARE_ENGINE_APP;
CREATE USER IF NOT EXISTS SHARE_ENGINE_SVC TYPE = SERVICE DEFAULT_ROLE = SHARE_ENGINE_APP DEFAULT_WAREHOUSE = COMPUTE_WH;
ALTER USER SHARE_ENGINE_SVC SET RSA_PUBLIC_KEY = '<PUBLIC_KEY>';
GRANT ROLE SHARE_ENGINE_APP TO USER SHARE_ENGINE_SVC;
"""


BOOTSTRAP = """-- Run ONCE in the destination account as ACCOUNTADMIN (Snowsight worksheet). Source: <SOURCE>
CREATE DATABASE IF NOT EXISTS SHARE_ENGINE_SRC FROM SHARE <SOURCE>.SHARE_ENGINE_CODE;
CREATE DATABASE IF NOT EXISTS SHARE_ENGINE;
CREATE SCHEMA IF NOT EXISTS SHARE_ENGINE.CORE;
CREATE OR REPLACE PROCEDURE SHARE_ENGINE.CORE.BOOTSTRAP()
RETURNS VARIANT LANGUAGE PYTHON RUNTIME_VERSION = '3.12' PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'run'
COMMENT = 'owner = the admin who pasted this; objects it creates stay owned by that role, also when the app calls it'
EXECUTE AS OWNER
AS <DQ>
def run(session):
    # copy the engine code from the source share, then run its DDL rows (ddl/..) in name order
    session.sql("CREATE TABLE IF NOT EXISTS SHARE_ENGINE.CORE.CODE (NAME STRING, BODY STRING, VERSION STRING, "
                "UPDATED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP())").collect()
    session.sql("DELETE FROM SHARE_ENGINE.CORE.CODE").collect()
    session.sql("INSERT INTO SHARE_ENGINE.CORE.CODE SELECT * FROM SHARE_ENGINE_SRC.CORE.CODE").collect()
    done = []
    for r in session.sql("SELECT NAME, BODY FROM SHARE_ENGINE.CORE.CODE WHERE STARTSWITH(NAME, 'ddl/') "
                         "ORDER BY NAME").collect():
        proc = r["NAME"].endswith("_proc.sql")
        for stmt in [r["BODY"]] if proc else r["BODY"].split(";\\n"):
            if not proc:  # plain DDL: drop comment lines (a statement may start with one)
                stmt = "\\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--"))
            stmt = stmt.strip().rstrip(";")
            if stmt:
                session.sql(stmt).collect()
        if r["NAME"].endswith("_proc.sql"):  # ENGINE_APP = same code, owner's rights (for the app role)
            body = r["BODY"].strip().rstrip(";")
            session.sql(body.replace("SHARE_ENGINE.CORE.ENGINE(", "SHARE_ENGINE.CORE.ENGINE_APP(", 1)
                            .replace("EXECUTE AS CALLER", "EXECUTE AS OWNER", 1)).collect()
        done.append(r["NAME"])
    try:
        session.sql("GRANT USAGE ON PROCEDURE SHARE_ENGINE.CORE.ENGINE_APP(VARCHAR, VARIANT) TO ROLE SHARE_ENGINE_APP").collect()
    except Exception:
        pass  # no app role yet
    return {"ran": done}
<DQ>;
CALL SHARE_ENGINE.CORE.BOOTSTRAP();
"""


def stage_progress(s):
    """Done vs total per stage, for progress bars. Pack: own FILES (the plan) vs PROGRESS 'pack'. Unpack: the
    mounted source FILES vs PROGRESS 'unpack' (a new pack version clears unpack progress, so done <= total)."""
    out = []
    for step, files in (("pack", f"{PACK}.FILES"), ("unpack", "MIG_SRC_PACK.CORE.FILES")):
        try:
            plan = rows(s, f"SELECT STAGE_KEY K, COUNT(DISTINCT BATCH_ID) B, COALESCE(SUM(SIZE), 0) S, COUNT(*) N "
                           f"FROM {files} GROUP BY 1")
            done = {r["K"]: r for r in rows(s, f"SELECT STAGE_KEY K, COUNT(*) B, COALESCE(SUM(BYTES), 0) S "
                                               f"FROM {PACK}.PROGRESS WHERE STEP = ? GROUP BY 1", [step])}
        except Exception:
            continue  # no pack here, or no source mounted
        if not done:
            continue  # unpack: nothing unpacked yet; pack: an own copy from a relay was never packed here
        for p in plan:
            d = done.get(p["K"]) or {"B": 0, "S": 0}
            out.append({"step": step, "stage": p["K"], "files": int(p["N"]),
                        "batches_done": int(d["B"]), "batches": int(p["B"]),
                        "gb_done": round(int(d["S"]) / 1e9, 2), "gb": round(int(p["S"]) / 1e9, 2),
                        "pct": round(100 * min(int(d["B"]) / max(int(p["B"]), 1), 1.0))})
    return out


def progress(s, args):
    job = str(args.get("job") or "")
    out = {}
    if job:
        if not JOB_RE.match(job):
            raise ValueError("bad job id")
        try:
            out["status"] = json.loads(rows(s, f"SELECT SYSTEM$GET_SERVICE_STATUS('{job}') S")[0]["S"])
        except Exception as e:
            out["status"] = str(e)[:200]
        try:
            text = rows(s, f"SELECT SYSTEM$GET_SERVICE_LOGS('{job}', '0', 'main', 300) L")[0]["L"]
            out["log"] = [l for l in text.splitlines() if l.strip() and "level=" not in l][-60:]  # no Ray noise
        except Exception as e:
            out["log"] = [str(e)[:200]]
    if exists(s, "SHOW TABLES LIKE 'PROGRESS' IN SCHEMA MIGRATION_PACK.CORE"):
        out["batches"] = rows(s, f"SELECT STEP, STAGE_KEY, COUNT(*) BATCHES, SUM(FILES) FILES, "
                                 f"ROUND(SUM(BYTES) / 1e9, 2) GB, MAX(ENDED_AT)::STRING LAST FROM {PACK}.PROGRESS "
                                 "GROUP BY 1, 2 ORDER BY LAST DESC")
        out["stages"] = stage_progress(s)
    out["reports"] = rows(s, f"SELECT JOB, ACTION, SOURCE, PACK_VERSION, STATE, DETAIL, AT::STRING AT FROM {CORE}.REPORTS "
                             "ORDER BY AT DESC LIMIT 20")
    out["jobs"] = [{"name": r["name"], "status": r["status"], "created": str(r["created_on"])}
                   for r in rows(s, f"SHOW JOB SERVICES IN SCHEMA {CORE}")][-10:]
    return out


def mounted_from(s, db):
    """'ORG.ACCT.SHARE' for an imported database, '' when it is not imported, None when it does not exist."""
    for r in rows(s, f"SHOW DATABASES LIKE '{db}'"):
        if r["name"] == db:
            return str(r.get("origin") or "") if str(r.get("kind", "")).upper() == "IMPORTED DATABASE" else ""
    return None


def mount(s, args):
    """Destination: mount MIG_PACK + MIG_<DB> of the source and read its manifest. A mount of the same name from
    another source (e.g. an expired account) is dropped first; only imported databases are ever dropped."""
    source = names([args.get("source")], ACCT_RE, "source (ORG.ACCOUNT)")[0]
    def attach(db, share):
        org = mounted_from(s, db)
        want = f"{source}.{share}"
        if org and org.replace('"', "").upper() != want:
            s.sql(f"DROP DATABASE {db}").collect()
        elif org == "":
            raise ValueError(f"{db} exists here and is not a mounted share; rename it first")
        s.sql(f"CREATE DATABASE IF NOT EXISTS {db} FROM SHARE {want}").collect()
    attach("MIG_SRC_PACK", "MIG_PACK")
    data = b"".join(r["DATA"] for r in s.sql("SELECT DATA FROM MIG_SRC_PACK.CORE.CHUNKS WHERE PATH = 'manifest.json' "
                                             "ORDER BY PART_NO").collect())
    m = json.loads(data)
    for db in m["databases"]:
        attach(f"MIG_SRC_{db}", f"MIG_{db}")
    existing = {r["name"]: r["comment"] for r in rows(s, "SHOW DATABASES")}
    types = {}
    for o in m["objects"]:
        types[o["type"]] = types.get(o["type"], 0) + 1
    return {"source": source, "version": m.get("version"), "databases": m["databases"],
            "exists_here": [d for d in m["databases"] if d in existing],
            "schemas": sorted({f"{o['db']}.{o['schema']}" for o in m["objects"]}),
            "types": [{"type": t, "count": n} for t, n in sorted(types.items())],
            "images_packed": bool(m.get("images_packed")),
            "stages": [{"stage": f"{o['db']}.{o['schema']}.{o['name']}", "files": o["totals"]["count"],
                        "gb": round(o["totals"]["bytes"] / 1e9, 2)} for o in m["objects"] if o.get("totals")],
            "objects": len(m["objects"]), "compute_pools": [p["name"] for p in m.get("compute_pools", [])],
            "manual": [f"{o['type']} {o['db']}.{o['schema']}.{o['name']}" for o in m["objects"]
                       if o["method"] == "manual"]}


def install(s, args):
    """Destination: unpack as an ML job in this account. keep_pack: own copy of the pack + own MIG_* shares, so
    this account can send it on without a new pack."""
    source = names([args.get("source")], ACCT_RE, "source (ORG.ACCOUNT)")[0]
    only = names(args.get("only"), KEY_RE, "stage")
    size = str(args.get("size") or "LARGE").upper()
    verify = str(args.get("verify") or "size").lower()
    pools = str(args.get("pools") or "ALL").upper()
    parallel = int(args.get("parallel") or 1)
    schemas = names(args.get("schemas"), SCHEMA_RE, "schema (DB.SCHEMA)")
    types = names(args.get("types"), NAME_RE, "object type")
    nexts = names(args.get("next_accounts"), ACCT_RE, "next account (ORG.ACCOUNT)")
    warehouse = one(args.get("warehouse"), NAME_RE, "warehouse", "COMPUTE_WH")
    pool = one(args.get("pool"), NAME_RE, "compute pool")
    if set(types) - TYPES:
        raise ValueError(f"unknown object types {sorted(set(types) - TYPES)}; one of {sorted(TYPES)}")
    if str(args.get("images") or "NONE").upper() != "NONE":
        raise ValueError(NO_DOCKER)
    if nexts and not args.get("keep_pack", True):
        raise ValueError("next accounts need keep_pack (the own pack copy is what they receive)")
    if nexts and (schemas or types):
        raise ValueError("next accounts need all objects: clear the schema and type filters")
    if size not in SIZES or verify not in ("size", "full") or not 1 <= parallel <= 8 \
            or not re.match(r"^[A-Z0-9_,$]+$", pools):
        raise ValueError("install: size, verify size|full, parallel 1-8, pools ALL|NONE|NAME,...")
    m = mount(s, {"source": source})
    argv = ["--action", "install", "--source", source, "--only", ",".join(only), "--size", size,
            "--verify", verify, "--parallel", str(parallel), "--pools", pools, "--warehouse", warehouse,
            "--schemas", ",".join(schemas), "--types", ",".join(types), "--targets", ",".join(nexts)]
    argv += ["--skip-files"] if args.get("skip_files") else []
    argv += ["--keep-pack"] if args.get("keep_pack", True) else []
    argv += ["--force"] if args.get("force") else []
    argv += ["--no-unpack"] if args.get("unpack") is False else []
    argv += ["--stages-only"] if args.get("objects") is False else []
    if args.get("unpack") is False and not args.get("keep_pack", True):
        raise ValueError("nothing to do: unpack is off and keep_pack is off")
    job = start_job(s, ["unpack/"], argv, pool)
    return {"job": job, "source": source, "version": m["version"], "databases": m["databases"],
            "only": only, "schemas": schemas, "types": types, "next_accounts": nexts,
            "keep_pack": bool(args.get("keep_pack", True))}


def update_code(s, args):
    """Destination: newest engine code from the source's SHARE_ENGINE_CODE share."""
    return json.loads(rows(s, "CALL SHARE_ENGINE.CORE.BOOTSTRAP()")[0]["BOOTSTRAP"])


AUTO_TASK = f"{CORE}.AUTO_INSTALL"


def auto_set(s, args):
    """Destination: enable (with the install options) or disable the auto-install task. The options are stored in
    REGISTRY (ACTION 'auto'); the task calls ENGINE('auto') every 30 minutes."""
    on = bool(args.get("enabled"))
    if on:
        opts = {k: args[k] for k in ("source", "only", "size", "verify", "parallel", "pools", "keep_pack", "force",
                                     "objects", "schemas", "types", "skip_files", "next_accounts", "warehouse",
                                     "pool") if k in args}
        names([opts.get("source")], ACCT_RE, "source (ORG.ACCOUNT)")
        s.sql(f"INSERT INTO {CORE}.REGISTRY (ACCOUNT, ACTION, DBS, NOTE) SELECT ?, 'auto', PARSE_JSON(?), 'enabled'",
              params=[opts["source"].upper(), json.dumps(opts)]).collect()
        s.sql(f"CREATE TASK IF NOT EXISTS {AUTO_TASK} WAREHOUSE = COMPUTE_WH SCHEDULE = '30 MINUTE' "
              f"AS CALL {CORE}.ENGINE('auto', PARSE_JSON('{{}}'))").collect()
        s.sql(f"ALTER TASK {AUTO_TASK} RESUME").collect()
    elif exists(s, f"SHOW TASKS LIKE 'AUTO_INSTALL' IN SCHEMA {CORE}"):
        s.sql(f"ALTER TASK {AUTO_TASK} SUSPEND").collect()
        s.sql(f"INSERT INTO {CORE}.REGISTRY (ACCOUNT, ACTION, NOTE) SELECT '', 'auto', 'disabled'").collect()
    return auto_state(s)


def auto_state(s):
    t = [r for r in rows(s, f"SHOW TASKS LIKE 'AUTO_INSTALL' IN SCHEMA {CORE}")] \
        if exists(s, f"SHOW TASKS LIKE 'AUTO_INSTALL' IN SCHEMA {CORE}") else []
    last = rows(s, f"SELECT DBS, NOTE, AT::STRING AT FROM {CORE}.REGISTRY WHERE ACTION = 'auto' ORDER BY AT DESC LIMIT 1")
    done = rows(s, f"SELECT PACK_VERSION V, STATE, AT::STRING AT FROM {CORE}.REPORTS WHERE ACTION = 'install' "
                   "ORDER BY AT DESC LIMIT 1")
    return {"task": t[0]["state"] if t else "none", "options": json.loads(last[0]["DBS"]) if last and last[0]["DBS"] else None,
            "last_change": last[0] if last else None, "last_install": done[0] if done else None}


def auto(s, args):
    """Run by the task: install once when the source pack version is new and no install job runs."""
    st = auto_state(s)
    opts = st["options"]
    if st["task"] != "started" or not opts:
        return {"skipped": "auto is off"}
    running = [r for r in rows(s, f"SHOW JOB SERVICES IN SCHEMA {CORE}") if r["status"] in ("PENDING", "RUNNING")]
    if running:
        return {"skipped": f"job {running[0]['name']} still {running[0]['status']}"}
    m = mount(s, {"source": opts["source"]})
    done = rows(s, f"SELECT COUNT(*) N FROM {CORE}.REPORTS WHERE ACTION = 'install' AND PACK_VERSION = ? "
                   "AND STATE LIKE 'done%'", params=[m["version"]])[0]["N"]
    if done or not m["version"]:
        return {"skipped": f"version {m['version']} already installed"}
    return {"started": install(s, opts)}


def registry(s, args):
    """Accounts tab: last action per account sent from here, and the latest job reports of this account."""
    sent = rows(s, f"""SELECT ACCOUNT, MAX_BY(ACTION, AT) LAST_ACTION, MAX_BY(PACK_VERSION, AT) PACK_VERSION,
                          MAX_BY(STAGES, AT) STAGES, MAX_BY(NOTE, AT) NOTE, MAX(AT)::STRING AT
                   FROM {CORE}.REGISTRY WHERE ACTION <> 'auto' GROUP BY 1 ORDER BY AT DESC""")
    for r in sent:
        r["STAGES"] = json.loads(r["STAGES"]) if r["STAGES"] else []
    return {"me": me(s), "sent": sent, "reports": progress(s, {})["reports"]}


CLEANUP = ("migration_wh", "sse_stages", "mounts", "own_pack")


def cleanup(s, args):
    """Deletes, each guarded. Without confirm == what, only lists what would be dropped."""
    what = str(args.get("what") or "")
    if what not in CLEANUP:
        raise ValueError(f"what: one of {CLEANUP}")
    go = args.get("confirm") == what
    if what == "migration_wh":
        wh = rows(s, "SHOW WAREHOUSES LIKE 'MIGRATION_WH'")
        busy = wh and (int(wh[0]["running"]) or int(wh[0]["queued"]))
        if go and wh and not busy:
            s.sql("DROP WAREHOUSE IF EXISTS MIGRATION_WH").collect()
        return {"targets": ["MIGRATION_WH"] if wh else [], "blocked": "queries running" if busy else None,
                "dropped": bool(go and wh and not busy)}
    if what == "sse_stages":
        found = []
        for db in rows(s, "SHOW DATABASES"):
            if str(db.get("kind", "")).upper() == "STANDARD" and db["name"] not in ("SNOWFLAKE", "SNOWFLAKE_SAMPLE_DATA"):
                try:
                    st = rows(s, f"SHOW STAGES IN DATABASE {db['name']}")
                    have = {(r["schema_name"], r["name"]) for r in st}
                    # engine copies (*_MIG_SSE), or X_SSE next to its original X (e.g. H3_SSE from pack_h3.py)
                    found += [f"{db['name']}.{r['schema_name']}.{r['name']}" for r in st
                              if r["name"].endswith("_MIG_SSE")
                              or (r["name"].endswith("_SSE") and (r["schema_name"], r["name"][:-4]) in have)]
                except Exception:
                    pass
        if go:
            for f in found:
                s.sql(f"DROP STAGE IF EXISTS {'.'.join(chr(34) + p + chr(34) for p in f.split('.'))}").collect()
        return {"targets": found, "dropped": bool(go)}
    if what == "mounts":
        found = [r["name"] for r in rows(s, "SHOW DATABASES LIKE 'MIG_SRC_%'")
                 if str(r.get("kind", "")).upper() == "IMPORTED DATABASE"]
        ok = own_copy_ok(s)
        if go and ok:
            for d in found:
                s.sql(f"DROP DATABASE IF EXISTS {d}").collect()
        return {"targets": found, "blocked": None if ok else "no verified own pack copy; the mounts are the only copy",
                "dropped": bool(go and ok)}
    # own_pack
    out = [x for x in status(s, {})["shares"].values() if x["total"]]
    if go and not out:
        s.sql("DROP DATABASE IF EXISTS MIGRATION_PACK").collect()
    return {"targets": ["MIGRATION_PACK"], "blocked": "this account shares the pack to other accounts" if out else None,
            "dropped": bool(go and not out)}


def own_copy_ok(s):
    """This account's own pack is complete (every stage complete or empty; SHA-256 per file present)."""
    try:
        st = status(s, {})
        return bool(st["pack"]) and bool(st["stages"]) and all(
            x["state"].startswith("complete") or x["state"] == "empty" for x in st["stages"])
    except Exception:
        return False


def cancel(s, args):
    job = str(args.get("job") or "")
    if not JOB_RE.match(job):
        raise ValueError("bad job id")
    s.sql(f"DROP SERVICE IF EXISTS {job}").collect()
    return {"cancelled": job}


ACTIONS = {"status": status, "catalog": catalog, "db_objects": db_objects, "stage_counts": stage_counts,
           "publish": publish, "remove": remove,
           "check_targets": check_targets,
           "bootstrap_sql": bootstrap_sql, "progress": progress, "cancel": cancel,
           "mount": mount, "install": install, "update_code": update_code,
           "auto_set": auto_set, "auto_state": lambda s, a: auto_state(s), "auto": auto,
           "registry": registry, "cleanup": cleanup}


def run(session, action, args):
    action = str(action or "").lower()
    if action not in ACTIONS:
        raise ValueError(f"unknown action {action!r}; one of {sorted(ACTIONS)}")
    if isinstance(args, str):  # a VARIANT can arrive as JSON text
        args = json.loads(args or "{}")
    return ACTIONS[action](session, args if isinstance(args, dict) else {})
$$;
