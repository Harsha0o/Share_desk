"""List every object in the given databases and decide how each one moves. Read-only.

usage: python inventory.py --databases DB1,DB2 [--connection NAME] [--warehouse WH] [--out manifest.json]"""
import argparse, json

from common import FORMAT, fqn, get_session, list_query_id, log, run

# SHOW command -> (TYPE, GET_DDL type). GET_DDL has no STAGE type; stages are rebuilt from SHOW STAGES.
SIMPLE = [("SEQUENCES", "SEQUENCE", "SEQUENCE"), ("FILE FORMATS", "FILE_FORMAT", "FILE_FORMAT"),
          ("TAGS", "TAG", "TAG"), ("MASKING POLICIES", "POLICY", "POLICY"),
          ("ROW ACCESS POLICIES", "POLICY", "POLICY"), ("STREAMS", "STREAM", "STREAM"), ("PIPES", "PIPE", "PIPE"),
          ("TASKS", "TASK", "TASK"), ("ALERTS", "ALERT", "ALERT"), ("SEMANTIC VIEWS", "SEMANTIC_VIEW", "SEMANTIC_VIEW"),
          ("STREAMLITS", "STREAMLIT", "STREAMLIT")]


def show(s, what, db, schema):
    try:
        return [r.as_dict() for r in run(s, f"SHOW {what} IN SCHEMA {fqn(db, schema)}")]
    except Exception as e:  # a type the edition does not support: report, do not fail the whole run
        log(f"SHOW {what} IN {db}.{schema} failed: {str(e)[:120]}")
        return []


def obj(db, schema, typ, name, ddl_type, method, **extra):
    return {"db": db, "schema": schema, "type": typ, "name": name, "ddl_type": ddl_type, "method": method, **extra}


def schema_objects(s, db, schema):
    out = []
    for r in show(s, "TABLES", db, schema):
        flags = {k: str(r.get(k, "N")).upper() == "Y" for k in ("is_dynamic", "is_iceberg", "is_hybrid", "is_external")}
        if flags["is_dynamic"]:
            out.append(obj(db, schema, "DYNAMIC_TABLE", r["name"], "TABLE", "ddl"))
        elif flags["is_iceberg"] or flags["is_hybrid"] or flags["is_external"]:
            out.append(obj(db, schema, "TABLE", r["name"], None, "manual",
                           reason="iceberg/hybrid/external table: storage is outside the share path"))
        elif str(r.get("kind", "TABLE")).upper() == "TEMPORARY":
            continue
        else:
            out.append(obj(db, schema, "TABLE", r["name"], "TABLE", "data", rows=r.get("rows"), bytes=r.get("bytes")))
    for r in show(s, "VIEWS", db, schema):
        out.append(obj(db, schema, "VIEW", r["name"], "VIEW", "ddl"))
    for what, typ in (("FUNCTIONS", "FUNCTION"), ("PROCEDURES", "PROCEDURE")):
        for r in show(s, what, db, schema):
            if str(r.get("is_builtin", "N")).upper() == "Y" or r.get("schema_name") != schema:
                continue
            sig = r["arguments"].split(" RETURN ")[0]  # NAME(VARCHAR, NUMBER)
            out.append(obj(db, schema, typ, r["name"], typ, "ddl", signature=sig[len(r["name"]):]))
    for r in show(s, "STAGES", db, schema):
        if "INTERNAL" in str(r.get("type", "")).upper() and "TEMPORARY" not in str(r.get("type", "")).upper():
            out.append(obj(db, schema, "STAGE", r["name"], None, "files",
                           directory=str(r.get("directory_enabled", "N")).upper() == "Y", comment=r.get("comment") or ""))
        else:
            out.append(obj(db, schema, "STAGE", r["name"], None, "manual",
                           reason="external stage: needs a storage integration in the target account", url=r.get("url")))
    for what, typ, ddl in SIMPLE:
        for r in show(s, what, db, schema):
            extra = {}
            if typ == "STREAMLIT":
                extra = {"warehouse": r.get("query_warehouse")}
            if typ == "TASK":
                extra = {"warehouse": r.get("warehouse"), "state": r.get("state")}
            out.append(obj(db, schema, typ, r["name"], ddl, "ddl", **extra))
    for r in show(s, "IMAGE REPOSITORIES", db, schema):
        out.append(obj(db, schema, "IMAGE_REPOSITORY", r["name"], None, "image", url=r.get("repository_url"),
                       images=list_images(s, db, schema, r["name"])))
    return out


def list_images(s, db, schema, repo):
    """Image name and tag pairs in one SPCS image repository (moved as docker save tars, see pack.py)."""
    try:
        rows = [r.as_dict() for r in run(s, f"SHOW IMAGES IN IMAGE REPOSITORY {fqn(db, schema, repo)}")]
    except Exception as e:
        log(f"SHOW IMAGES IN {db}.{schema}.{repo} failed: {str(e)[:120]}")
        return []
    out = []
    for r in rows:
        tags = r.get("tags") or ""
        tags = tags.strip("[]").replace('"', "").split(",") if isinstance(tags, str) else list(tags)
        for t in [x.strip() for x in tags if x.strip()] or ["latest"]:
            out.append({"image": r.get("image_name"), "tag": t, "digest": r.get("digest")})
    return out


def stage_totals(s, db, schema, name):
    """File count and bytes of an internal stage, aggregated on the server (no per-file rows to the client)."""
    qid = list_query_id(s, f"@{fqn(db, schema, name)}")
    r = run(s, f'SELECT COUNT(*) N, COALESCE(SUM("size"), 0) B, COALESCE(MAX("size"), 0) M '
               f"FROM TABLE(RESULT_SCAN('{qid}'))")[0]
    return {"count": int(r["N"]), "bytes": int(r["B"]), "max": int(r["M"])}


def build_manifest(s, databases):
    me = run(s, "SELECT CURRENT_ORGANIZATION_NAME() O, CURRENT_ACCOUNT_NAME() A, CURRENT_REGION() R")[0]
    objects = []
    for db in databases:
        kind = [r for r in run(s, "SHOW DATABASES") if r["name"] == db]
        if not kind:
            raise SystemExit(f"ERROR: database {db} not found or no access")
        if str(kind[0]["kind"]).upper() != "STANDARD":
            raise SystemExit(f"ERROR: {db} is {kind[0]['kind']}; only STANDARD databases can be migrated")
        for r in run(s, f"SHOW SCHEMAS IN DATABASE {fqn(db)}"):
            if r["name"] != "INFORMATION_SCHEMA":
                objects.append(obj(db, r["name"], "SCHEMA", r["name"], None, "ddl"))
                objects += schema_objects(s, db, r["name"])
    for o in objects:  # stage totals (per-file rows go to the FILES table at pack time) and live Streamlit files
        if o["method"] == "files":
            o["totals"] = stage_totals(s, o["db"], o["schema"], o["name"])
        elif o["type"] == "STREAMLIT":
            base = f"snow://streamlit/{o['db']}.{o['schema']}.{o['name']}/versions/live/"
            try:
                files = run(s, f"LIST '{base}'")
            except Exception as e:
                log(f"cannot list {base}: {str(e)[:120]}")
                files = []
            o["files"] = [{"path": f["name"].split("/versions/live/", 1)[1], "size": int(f["size"])}
                          for f in files]
    refs = sorted({o.get("warehouse") for o in objects if o.get("warehouse")})
    # Compute pools are account objects; settings are kept so the target can create the same pools.
    pools = [{"name": r["name"], "family": r["instance_family"], "min_nodes": int(r["min_nodes"]),
              "max_nodes": int(r["max_nodes"]), "auto_suspend_secs": int(r["auto_suspend_secs"])}
             for r in run(s, "SHOW COMPUTE POOLS") if not r["name"].startswith("SYSTEM_COMPUTE_POOL")]
    return {"format": FORMAT, "source": f"{me['O']}.{me['A']}", "region": me["R"], "databases": databases,
            "account_objects_needed": {"warehouses": refs}, "compute_pools": pools, "objects": objects}


def summary(m):
    counts = {}
    for o in m["objects"]:
        counts.setdefault((o["type"], o["method"]), 0)
        counts[(o["type"], o["method"])] += 1
    lines = [f"source {m['source']} ({m['region']}), databases {m['databases']}", "TYPE | METHOD | COUNT"]
    lines += [f"{t} | {meth} | {n}" for (t, meth), n in sorted(counts.items())]
    totals = [o["totals"] for o in m["objects"] if o.get("totals")]
    big = sum(1 for o in m["objects"] if o.get("totals") and o["totals"]["max"] > 5 * 10**9)
    lines.append(f"stage files: {sum(t['count'] for t in totals)}, {sum(t['bytes'] for t in totals) / 1e9:.2f} GB"
                 + (f" ({big} stages have files over 5 GB: client path at unpack)" if big else ""))
    images = [i for o in m["objects"] for i in o.get("images", [])]
    if images:
        lines.append(f"images: {len(images)} tags in "
                     f"{sum(1 for o in m['objects'] if o['type'] == 'IMAGE_REPOSITORY')} repositories "
                     "(moved only with --images; needs Docker)")
    lines.append(f"tables: {sum(int(o.get('bytes') or 0) for o in m['objects'] if o['method'] == 'data') / 1e9:.2f} GB")
    lines += [f"MANUAL {o['db']}.{o['schema']}.{o['name']} ({o['type']}): {o['reason']}"
              for o in m["objects"] if o["method"] == "manual"]
    lines.append(f"warehouses the target needs: {m['account_objects_needed']['warehouses'] or 'none'}")
    lines += [f"compute pool {p['name']}: {p['family']}, {p['min_nodes']}-{p['max_nodes']} nodes, "
              f"auto-suspend {p['auto_suspend_secs']} s" for p in m.get("compute_pools", [])]
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--databases", required=True, help="comma-separated, e.g. SALES,VIDEO_GEN")
    ap.add_argument("--connection", default="")
    ap.add_argument("--warehouse", default="COMPUTE_WH")
    ap.add_argument("--out", default="manifest.json")
    a = ap.parse_args()
    s = get_session(a.connection, a.warehouse)
    m = build_manifest(s, [d.strip().upper() for d in a.databases.split(",") if d.strip()])
    with open(a.out, "w") as f:
        json.dump(m, f, indent=2, default=str)
    print(summary(m))
    log(f"manifest written to {a.out}")


if __name__ == "__main__":
    main()
