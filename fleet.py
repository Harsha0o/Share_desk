"""Fleet helpers for the app's Fleet tab: logins from a CSV, per-account compare with the source pack, and parallel
engine calls. No Streamlit calls here, so the functions are safe in worker threads. Passwords and tokens stay in
memory: they are never logged, returned or written to disk."""
import json, re
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

import engine_install

URL_RE = re.compile(r"app\.snowflake\.com/([A-Za-z0-9_]+)/([A-Za-z0-9_]+)", re.I)
HOST_RE = re.compile(r"(?:https?://)?([A-Za-z0-9_]+)-([A-Za-z0-9_]+)\.snowflakecomputing\.com", re.I)
PAIR_RE = re.compile(r"^([A-Za-z0-9_]+)[.-]([A-Za-z0-9_]+)$")
NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")
FINAL = ("DONE", "FAILED", "CANCELLED", "INTERNAL_ERROR")


def login_account(cell):
    """ORG-ACCOUNT (login form) from an account URL or ID, or None."""
    c = str(cell or "").strip()
    m = URL_RE.search(c) or HOST_RE.search(c) or PAIR_RE.match(c)
    return f"{m.group(1)}-{m.group(2)}".upper() if m else None


def logins_from_csv(upload):
    """(blocks, problems). One connection block per row: label, url (or account), user, password [passcode] or
    token. The blocks hold the secrets; only the app session keeps them."""
    df = pd.read_csv(upload, dtype=str).fillna("")
    cols = {c.lower().strip(): c for c in df.columns}
    need = [k for k in ("label", "user") if k not in cols]
    if need or not ({"url", "account"} & set(cols)):
        return {}, [f"CSV needs columns label, url (or account), user, password or token; missing: "
                    f"{need + ([] if {'url', 'account'} & set(cols) else ['url'])}"]
    blocks, problems = {}, []
    for i, r in df.iterrows():
        get = lambda k: str(r[cols[k]]).strip() if k in cols else ""  # noqa: E731
        name = re.sub(r"[^A-Za-z0-9_]", "_", get("label")).upper()
        acct = login_account(get("url") or get("account"))
        if not name or not NAME_RE.match(name) or not acct:
            problems.append(f"row {i + 2}: label or url/account not readable")
            continue
        b = {"account": acct, "user": get("user"), "role": "ACCOUNTADMIN", "warehouse": "COMPUTE_WH"}
        if get("token"):
            b.update(auth="pat", token=get("token"))
        elif get("password"):
            b.update(auth="password", password=get("password"), passcode=get("passcode"))
        else:
            problems.append(f"row {i + 2} ({name}): no password or token")
            continue
        blocks[name] = b
    return blocks, problems


def call(conn, action, args=None):
    """ENGINE_APP call on a raw connection; raises with the real reason (last 'XError: ...' line)."""
    try:
        res = conn.cursor().execute("CALL SHARE_ENGINE.CORE.ENGINE_APP(%s, PARSE_JSON(%s))",
                                    (action, json.dumps(args or {}))).fetchone()[0]
        return json.loads(res)
    except Exception as e:
        msg = str(e).strip().splitlines()
        reason = next((l.strip() for l in reversed(msg) if re.match(r"^\s*\w+(Error|Exception): ", l)), msg[0] if msg else "")
        raise RuntimeError(reason.replace(" in function ENGINE_APP with handler run", "")[:300]) from None


def parallel(fn, items, workers=12):
    """[(item, result or {'error': ...})] in input order."""
    def safe(x):
        try:
            return fn(x)
        except Exception as e:
            return {"error": str(e).splitlines()[0][:300]}
    with ThreadPoolExecutor(max(1, min(workers, len(items)))) as ex:
        return list(zip(items, ex.map(safe, items)))


def plan_stages(source_stages, dest_counts):
    """Stages the destination must unpack: missing there, or a different file count or GB than the pack. A
    temporary SSE copy (X_SSE next to X) is skipped; empty stages need nothing."""
    have = {x["stage"]: x for x in dest_counts or [] if "files" in x}
    keys = {x["stage"] for x in source_stages}
    todo, same = [], []
    for x in source_stages:
        k = x["stage"]
        if k.endswith("_SSE") and k[:-4] in keys:
            continue
        if not x["files"]:
            continue
        h = have.get(k)
        (same if h and h["files"] == x["files"] and abs(h["gb"] - x["gb"]) < 0.01 else todo).append(k)
    return todo, same


def check_one(conn, source, src_region, src_stages, dbs):
    """Read-only state of one destination for the fleet table."""
    cur = conn.cursor()
    reg, me = cur.execute("SELECT CURRENT_REGION(), CURRENT_ORGANIZATION_NAME() || '.' || CURRENT_ACCOUNT_NAME()").fetchone()
    eng = engine_install.installed(cur)
    # SHOW SHARES columns: created_on, kind, owner_account (ORG.ACCOUNT), name, ...
    shares = sorted(str(r[3]).split(".")[-1] for r in cur.execute("SHOW SHARES").fetchall()
                    if r[1] == "INBOUND" and str(r[2]).upper() == source.upper())
    out = {"account": me, "region": reg, "same_region": reg == src_region, "engine": eng["version"] or eng["engine"],
           "engine_current": eng["engine"] and eng["version"] in (None, engine_install.bundle_rows()[1]),
           "sees_shares": "MIG_PACK" in shares and all(f"MIG_{d}" in shares for d in dbs), "db_exists": False}
    if out["engine_current"]:  # an older engine has no stage_counts: the compare then runs at start, after the update
        todo, same = [], []
        for d in dbs:
            c = call(conn, "stage_counts", {"db": d})
            out["db_exists"] = out["db_exists"] or c["exists"]
            t, sm = plan_stages([x for x in src_stages if x["stage"].startswith(d + ".")], c["stages"])
            todo, same = todo + t, same + sm
        out.update(to_unpack=todo, same=same)
    else:
        out["db_exists"] = any(r[1] in dbs for r in cur.execute("SHOW DATABASES").fetchall())
        out["to_unpack"] = "worked out at start (engine " + ("update" if eng["engine"] else "install") + " first)"
    return out


def start_one(conn, base, update_engine, src_stages, dbs, changed_only):
    """Engine install/update when needed, then one install job. changed_only: unpack only the stages that differ
    from the pack (worked out after the engine is there); with none, objects + own copy only (skip_files), because
    an empty 'only' list would mean every stage."""
    if update_engine:
        engine_install.install(conn.cursor())
    args = dict(base)
    if changed_only:
        only = []
        for d in dbs:
            c = call(conn, "stage_counts", {"db": d})
            only += plan_stages([x for x in src_stages if x["stage"].startswith(d + ".")], c["stages"])[0]
        args.update(only=only, skip_files=not only)
    return {"job": call(conn, "install", args)["job"], "only": args.get("only") or "all stages",
            "skip_files": bool(args.get("skip_files"))}


def progress_one(conn, job):
    """Job state, unpack % over all stages with batches, last install report state."""
    p = call(conn, "progress", {"job": job})
    s = p.get("status")
    state = s[0].get("status") if isinstance(s, list) and s else "UNKNOWN"
    un = [x for x in p.get("stages") or [] if x["step"] == "unpack" and x["batches"]]
    rep = next((x for x in p.get("reports") or [] if x.get("ACTION") == "install" and x.get("JOB")
                and job.endswith(x["JOB"])), None)
    pct = round(100 * sum(x["batches_done"] for x in un) / max(sum(x["batches"] for x in un), 1)) if un else 0
    return {"state": state, "pct": pct, "report": (rep or {}).get("STATE"),
            "last": ((p.get("log") or [""])[-1] or "")[:140], "stages": un}


def verify_one(conn, src_stages, stages, dbs):
    """After the install: files/GB of the chosen stages vs the pack, install errors, own pack and its share."""
    want = {x["stage"]: x for x in src_stages}
    now = {}
    for d in dbs:
        now.update({x["stage"]: x for x in call(conn, "stage_counts", {"db": d})["stages"] if "files" in x})
    bad = [f"{k}: {now.get(k, {}).get('files')} files / {now.get(k, {}).get('gb')} GB, pack {want[k]['files']} / "
           f"{want[k]['gb']}" for k in stages if k in want and (now.get(k, {}).get("files") != want[k]["files"]
                                                              or abs((now.get(k, {}).get("gb") or 0) - want[k]["gb"]) >= 0.01)]
    st = call(conn, "status", {})
    rep = next((x for x in call(conn, "progress", {}).get("reports") or [] if x.get("ACTION") == "install"), {})
    d = rep.get("DETAIL")
    d = json.loads(d) if isinstance(d, str) else (d or {})
    own = [x for x in st.get("stages") or [] if not (x["state"].startswith("complete") or x["state"] == "empty")]
    return {"files_ok": not bad, "mismatch": bad, "errors": len(d.get("errors") or {}),
            "own_pack": bool(st.get("pack")) and not own, "own_pack_version": (st.get("pack") or {}).get("version"),
            "relay_share": "MIG_PACK" in (st.get("shares") or {}), "seconds": d.get("seconds")}
