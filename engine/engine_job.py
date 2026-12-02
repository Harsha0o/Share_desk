"""Share engine ML job. Runs INSIDE an account, started by SHARE_ENGINE.CORE.ENGINE (never on a laptop).
Its folder holds the skill scripts copied from SHARE_ENGINE.CORE.CODE (pack/* or unpack/* -> flat files).

--action pack: pack missing/changed stages of --dbs with the pack skill (stages that still match are skipped by
               the skill itself), then add --targets to MIG_PACK, MIG_<DB> and SHARE_ENGINE_CODE.
--action install: (destination) unpack from --source with the unpack skill. --only limits which stages get files
               (all objects are still created). --schemas / --types limit which objects are created (SCHEMA rows of
               the chosen schemas always stay). --keep-pack keeps an own pack copy + own MIG_* shares, so this
               account can send the same pack on without packing again; --targets then adds the next accounts.
Every run writes one row to SHARE_ENGINE.CORE.REPORTS."""
import argparse, json, os, sys, time, traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

ap = argparse.ArgumentParser()
ap.add_argument("--action", required=True, choices=["pack", "install"])
ap.add_argument("--source", default="")
ap.add_argument("--verify", default="size")
ap.add_argument("--parallel", type=int, default=1)
ap.add_argument("--pools", default="ALL")
ap.add_argument("--keep-pack", action="store_true")
ap.add_argument("--force", action="store_true")
ap.add_argument("--no-unpack", action="store_true")
ap.add_argument("--stages-only", action="store_true")
ap.add_argument("--dbs", default="")
ap.add_argument("--only", default="")
ap.add_argument("--targets", default="")
ap.add_argument("--size", default="LARGE")
ap.add_argument("--codec", default="zstd")
ap.add_argument("--warehouse", default="COMPUTE_WH")
ap.add_argument("--skip-files", action="store_true")
ap.add_argument("--schemas", default="")
ap.add_argument("--types", default="")
a = ap.parse_args()


def csv(v):
    return [x.strip().upper() for x in v.split(",") if x.strip()]


def report(s, state, detail):
    job = os.environ.get("SNOWFLAKE_SERVICE_NAME", "")
    s.sql("INSERT INTO SHARE_ENGINE.CORE.REPORTS (JOB, ACTION, SOURCE, PACK_VERSION, STATE, DETAIL) "
          "SELECT ?, ?, ?, ?, ?, PARSE_JSON(?)",
          params=[job, a.action, detail.get("source"), detail.get("version"), state, json.dumps(detail)]).collect()


def share_code(s, targets):
    """SHARE_ENGINE_CODE: the engine code for the next accounts (their bootstrap mounts it)."""
    for share_sql in ("CREATE SHARE IF NOT EXISTS SHARE_ENGINE_CODE",
                      "GRANT USAGE ON DATABASE SHARE_ENGINE TO SHARE SHARE_ENGINE_CODE",
                      "GRANT USAGE ON SCHEMA SHARE_ENGINE.CORE TO SHARE SHARE_ENGINE_CODE",
                      "GRANT SELECT ON TABLE SHARE_ENGINE.CORE.CODE TO SHARE SHARE_ENGINE_CODE"):
        s.sql(share_sql).collect()
    for t in targets:
        s.sql(f"ALTER SHARE SHARE_ENGINE_CODE ADD ACCOUNTS = {t}").collect()


def send_on(s, m, targets):
    """Add the next accounts to the relay shares (same names as the source) and the code share."""
    return add_each(s, ["MIG_PACK"] + [f"MIG_{d}" for d in m["databases"]], targets)


def add_each(s, shares, targets):
    """One ALTER SHARE per account: one bad account (other region, wrong name, this account) must not block the
    others, as a single 'ADD ACCOUNTS = a, b, c' does. Returns the failures; the rest are added."""
    share_code(s, [])
    errors = []
    for t in targets:
        for share in list(shares) + ["SHARE_ENGINE_CODE"]:
            try:
                s.sql(f"ALTER SHARE {share} ADD ACCOUNTS = {t}").collect()
            except Exception as e:
                errors.append(f"{share} -> {t}: {str(e).splitlines()[-1][:200]}")
    return errors


def install(s, detail):
    import unpack
    from common import log, use_size
    unpack.PARALLEL = max(1, a.parallel)
    use_size(s, a.size)
    m = unpack.mount(s, a.source)
    detail.update(version=m.get("version"), databases=m["databases"])
    only = set(csv(a.only))
    if only:  # files only for the chosen stages; the other stages are created empty
        for o in m["objects"]:
            if o.get("totals") and f"{o['db']}.{o['schema']}.{o['name']}".upper() not in only:
                o["totals"] = None
    schemas, types = set(csv(a.schemas)), set(csv(a.types))
    filtered = bool(schemas or types)
    if filtered:  # objects of the chosen schemas and types only; a schema row is kept for every chosen schema
        m["objects"] = [o for o in m["objects"]
                        if (not schemas or f"{o['db']}.{o['schema']}".upper() in schemas)
                        and (not types or o["type"] in types or o["type"] == "SCHEMA")]
        detail.update(schemas=sorted(schemas), types=sorted(types), objects=len(m["objects"]))
        log(f"filter: {len(m['objects'])} objects (schemas {sorted(schemas) or 'all'}, types {sorted(types) or 'all'})")
    unpack.copy_pack_v2(s, m, a.keep_pack)
    # PROGRESS marks unpacked batches. They are valid only for the pack version they came from: a new version
    # starts clean, a retry of the same version resumes.
    same = s.sql("SELECT COUNT(*) N FROM SHARE_ENGINE.CORE.REPORTS WHERE ACTION = 'install' AND PACK_VERSION = ?",
                 params=[m.get("version") or ""]).collect()[0]["N"]
    if not same:
        keys = [f"{o['db']}.{o['schema']}.{o['name']}" for o in m["objects"] if o.get("totals")]
        for k in keys:
            s.sql("DELETE FROM MIGRATION_PACK.CORE.PROGRESS WHERE STEP = 'unpack' AND STAGE_KEY = ?", params=[k]).collect()
        log(f"new pack version {m.get('version')}: unpack progress cleared for {len(keys)} stages")
    report(s, "started", detail)  # a retry of this version resumes, also when this job dies
    if a.no_unpack:  # "Make own copy" only (keep_pack): copy + relay shares, no databases written
        unpack.relay(s, m, "", [("CORE", "CHUNKS"), ("CORE", "BLOBS"), ("CORE", "FILES")])
        detail["own_copy"] = True
        if csv(a.targets):
            send_on(s, m, csv(a.targets))
            detail["sent_to"] = csv(a.targets)
        s.sql(f"USE WAREHOUSE {a.warehouse}").collect()
        s.sql("DROP WAREHOUSE IF EXISTS MIGRATION_WH").collect()
        return "done"
    if a.stages_only:  # stages (and their schemas) only, no tables/procedures/other objects
        m["objects"] = [o for o in m["objects"] if o["type"] in ("SCHEMA", "STAGE")]
    unpack.check_target_dbs(s, m, a.force)
    errors = unpack.create_pools(s, m, a.pools)
    errors.update(unpack.create_all(s, m, a.skip_files, a.verify))
    if a.keep_pack and filtered:  # relay shares would grant tables that were not created here
        log("relay shares skipped: filtered install (the own pack copy is kept)")
    elif a.keep_pack:  # same share names as the source: this account can now send it on
        unpack.relay(s, m, "", [("CORE", "CHUNKS"), ("CORE", "BLOBS"), ("CORE", "FILES")])
        if csv(a.targets):
            send_on(s, m, csv(a.targets))
            detail["sent_to"] = csv(a.targets)
    detail.update(errors=errors, manual=[f"{o['type']} {o['db']}.{o['schema']}.{o['name']}" for o in m["objects"]
                                         if o["method"] == "manual"])
    s.sql(f"USE WAREHOUSE {a.warehouse}").collect()  # the report needs a warehouse after MIGRATION_WH is gone
    s.sql("DROP WAREHOUSE IF EXISTS MIGRATION_WH").collect()
    log("engine install done" + (f" with {len(errors)} failures" if errors else ""))
    return "done" if not errors else "done with failures"


def main():
    from common import get_session, log
    s = get_session("", a.warehouse or "COMPUTE_WH")
    me = s.sql("SELECT CURRENT_ORGANIZATION_NAME() || '.' || CURRENT_ACCOUNT_NAME() A").collect()[0]["A"]
    started, detail = time.time(), {"source": a.source or me, "dbs": csv(a.dbs), "targets": csv(a.targets)}
    try:
        if a.action == "install":
            state = install(s, detail)
            detail["seconds"] = round(time.time() - started)
            report(s, state, detail)
            return
        import pack
        # targets are added below, one by one; pack.share() would add them all in one statement
        failed = pack.run_pack(s, csv(a.dbs), "", a.size, a.codec, skip_files=a.skip_files, only=csv(a.only))
        share_errors = add_each(s, ["MIG_PACK"] + [f"MIG_{d}" for d in csv(a.dbs)], csv(a.targets))
        detail.update(ddl_failures=failed, share_errors=share_errors, seconds=round(time.time() - started))
        from common import read_bytes
        detail["version"] = json.loads(read_bytes(s, "MIGRATION_PACK.CORE.CHUNKS", "manifest.json")).get("version")
        report(s, "done" if not share_errors else "done with share failures", detail)
        log(f"engine pack done in {detail['seconds']} s" + (f"; {len(share_errors)} share grants failed: "
                                                             f"{share_errors[:5]}" if share_errors else ""))
    except BaseException as e:  # the skills stop with SystemExit on data errors
        detail.update(error=f"{type(e).__name__}: {e}"[:2000], trace=traceback.format_exc()[-3000:])
        report(s, "failed", detail)
        raise


if __name__ == "__main__":
    main()
