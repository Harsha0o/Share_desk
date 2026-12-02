"""Share Desk pipeline: pack once in the source, share to many destinations, unpack in each one and keep the pack.
No Streamlit calls here: the app calls start() once and tick() on each poll, so the work is safe in threads and
testable offline with a fake Ops. All heavy work runs as ML jobs inside Snowflake via ENGINE_APP."""
import time
from concurrent.futures import ThreadPoolExecutor

# self-contained folder: engine_install.py, fleet.py and engine/ are copies from ../share_engine
import engine_install  # bundled engine code + version hash
import fleet  # call(), plan_stages(), CSV logins

BUSY = {"PENDING", "RUNNING"}
FINAL = {"DONE", "FAILED", "CANCELLED", "INTERNAL_ERROR", "GONE"}


class Ops:
    """Everything that touches Snowflake. Tests replace it with a fake."""

    def call(self, conn, action, args=None):
        return fleet.call(conn, action, args)

    def whoami(self, conn):
        cur = conn.cursor()
        acct, region, role = cur.execute("SELECT CURRENT_ORGANIZATION_NAME() || '.' || CURRENT_ACCOUNT_NAME(), "
                                         "CURRENT_REGION(), CURRENT_ROLE()").fetchone()
        return {"account": acct, "region": region, "role": role}

    def engine_state(self, conn):
        """{'engine': bool, 'version': str|None, 'current': bool}. An unknown version counts as old (audit M4)."""
        e = engine_install.installed(conn.cursor())
        return {**e, "current": bool(e["engine"]) and e["version"] == engine_install.bundle_rows()[1]}

    def install_engine(self, conn):
        return engine_install.install(conn.cursor())


def now():
    return time.strftime("%d %b %H:%M:%S")


def job_state(progress, job=None, started=None, grace=900):
    """Service status of one job. A fresh job can have no readable status yet: then use SHOW JOB SERVICES, else
    PENDING during a grace period. Only after that is an unreadable job GONE, which is final (audit M5)."""
    p = progress or {}
    s = p.get("status")
    if isinstance(s, list) and s:
        return str(s[0].get("status") or "UNKNOWN").upper()
    short = str(job or "").split(".")[-1].upper()
    for j in p.get("jobs") or []:
        if short and str(j.get("name") or "").upper() == short:
            return str(j.get("status") or "PENDING").upper()
    if started and time.time() - started < grace:
        return "PENDING"
    return "GONE"


def busy_jobs(ops, conn):
    """Running engine jobs in one account: the lock for pack and install (audit H3)."""
    return [j["name"] for j in ops.call(conn, "progress", {}).get("jobs") or [] if str(j.get("status")).upper() in BUSY]


def pack_of(ops, conn):
    """The pack this account holds (own pack, or a kept copy), or None."""
    st = ops.call(conn, "status", {})
    p = st.get("pack")
    if not p:
        return None
    stages = [x for x in st.get("stages") or []]
    bad = [x["stage"] for x in stages if not (x["state"].startswith("complete") or x["state"] == "empty")]
    return {"account": st["me"]["account"], "region": st["me"]["region"], "version": p.get("version"),
            "databases": p.get("databases") or [], "complete": bool(stages) and not bad, "not_complete": bad,
            "files": sum(int(x.get("files") or 0) for x in stages), "gb": round(sum(float(x.get("gb") or 0) for x in stages), 2),
            "stages": stages, "shared_to": sorted({a for v in (st.get("shares") or {}).values() for a in v.get("accounts") or []})}


def covers(pack, dbs):
    """True when a complete pack holds every chosen database, so no new pack is needed."""
    return bool(pack) and pack["complete"] and set(dbs) <= set(pack["databases"])


def src_stages(pack, dbs):
    """Stages of the chosen databases with files, without temporary SSE copies (X_SSE next to X)."""
    keys = {x["stage"] for x in pack["stages"]}
    return [x for x in pack["stages"] if x["stage"].split(".")[0] in dbs and x.get("files")
            and not (x["stage"].endswith("_SSE") and x["stage"][:-4] in keys)]


class Run:
    """One pipeline run. Phases: pack -> install -> done | failed. Destinations: wait -> unpack -> done | failed."""

    def __init__(self, source, dbs, dests, opts):
        self.source, self.dbs, self.opts = source, list(dbs), dict(opts)
        self.dests = {d: {"step": "wait", "job": None, "pct": 0, "msg": "", "verify": None} for d in dests}
        self.phase, self.pack_job, self.pack_pct, self.repacked, self.pack_started = "new", None, 0, False, None
        self.log, self.error, self.src_account, self.stages = [], None, None, []

    # ------------------------------------------------------------------ helpers
    def note(self, text):
        self.log.insert(0, (now(), text))

    def finished(self):
        return self.phase in ("done", "failed")

    def counts(self):
        steps = [d["step"] for d in self.dests.values()]
        return {s: steps.count(s) for s in ("wait", "unpack", "done", "failed")}

    # ------------------------------------------------------------------ start
    def start(self, ops, conns, accounts):
        """conns: name -> connection; accounts: name -> ORG.ACCOUNT (from the login check)."""
        sc = conns[self.source]
        self.src_account = accounts[self.source]
        if not ops.engine_state(sc)["current"]:  # same rule as the destinations: update first, then run
            self.note(f"{self.source}: engine updated to {ops.install_engine(sc)['version']}.")
        running = busy_jobs(ops, sc)
        if running:
            return self.fail(f"source has a running job ({running[0]}); wait for it or cancel it first")
        targets = [accounts[d] for d in self.dests if accounts[d] != self.src_account]
        args = {"dbs": self.dbs, "targets": targets, "size": self.opts.get("size", "LARGE"),
                "codec": self.opts.get("codec", "zstd")}
        r = ops.call(sc, "publish", args)
        if r.get("packed"):
            self.phase, self.pack_job, self.repacked, self.pack_started = "pack", r["job"], True, time.time()
            self.note(f"Pack job {r['job']} started for {', '.join(self.dbs)}; it adds the accounts when done.")
        else:
            if r.get("errors"):
                self.note("Share errors: " + "; ".join(r["errors"])[:500])
            self.note(f"Existing pack {r.get('pack_version')} reused: no new pack, {len(r.get('added') or [])} share grants.")
            self.begin_install(ops, sc)
        return self

    def fail(self, why):
        self.phase, self.error = "failed", why
        self.note("Stopped: " + why)
        return self

    def begin_install(self, ops, sc):
        p = pack_of(ops, sc)
        if not covers(p, self.dbs):
            return self.fail("the source pack is not complete for the chosen databases: "
                             + ", ".join((p or {}).get("not_complete") or ["no pack"]))
        self.stages, self.phase = src_stages(p, self.dbs), "install"
        self.note(f"Pack {p['version']} ready: {p['files']} files, {p['gb']} GB. Installing in {len(self.dests)} accounts.")

    # ------------------------------------------------------------------ tick
    def tick(self, ops, conns):
        """Advance without blocking: one status read per job. Call it on every poll."""
        if self.phase == "pack":
            sc = conns[self.source]
            p = ops.call(sc, "progress", {"job": self.pack_job})
            pk = [x for x in p.get("stages") or [] if x["step"] == "pack" and x["batches"]]
            self.pack_pct = round(100 * sum(x["batches_done"] for x in pk) / max(sum(x["batches"] for x in pk), 1)) if pk else 0
            state = job_state(p, self.pack_job, self.pack_started)
            if state == "DONE":
                self.note("Pack job done.")
                self.begin_install(ops, sc)
            elif state in FINAL:
                return self.fail(f"pack job {self.pack_job} ended {state}: {((p.get('log') or [''])[-1])[:200]}")
        if self.phase == "install":
            waiting = [d for d, s in self.dests.items() if s["step"] == "wait"]
            if waiting:
                with ThreadPoolExecutor(min(8, len(waiting))) as ex:
                    list(ex.map(lambda d: self.start_dest(ops, d, conns[d]), waiting))
            for d, s in self.dests.items():
                if s["step"] == "unpack":
                    self.poll_dest(ops, d, conns[d])
            if all(s["step"] in ("done", "failed") for s in self.dests.values()):
                c = self.counts()
                self.phase = "done" if not c["failed"] else "failed"
                self.error = None if not c["failed"] else f"{c['failed']} of {len(self.dests)} accounts failed"
                self.note(f"Finished: {c['done']} done, {c['failed']} failed.")
        return self

    def start_dest(self, ops, name, conn):
        s = self.dests[name]
        try:
            if not ops.engine_state(conn)["current"]:
                v = ops.install_engine(conn)["version"]
                self.note(f"{name}: engine updated to {v}.")
            running = busy_jobs(ops, conn)
            if running:  # an install from an earlier session is still running: watch it, do not start a second one
                job = f"SHARE_ENGINE.CORE.{running[0]}"
                s.update(step="unpack", job=job, msg="attached to the running job", started=time.time())
                self.note(f"{name}: attached to running job {job}.")
                return
            args = {"source": self.src_account, "keep_pack": True, "size": self.opts.get("size", "LARGE"),
                    "verify": self.opts.get("verify", "size"), "pools": self.opts.get("pools", "NONE"),
                    "force": bool(self.opts.get("force"))}
            r = ops.call(conn, "install", args)
            s.update(step="unpack", job=r["job"], msg="unpack job started", started=time.time())
            self.note(f"{name}: unpack job {r['job']} started (pack {r.get('version')}).")
        except Exception as e:
            s.update(step="failed", msg=str(e).splitlines()[0][:300])
            self.note(f"{name}: {s['msg']}")

    def poll_dest(self, ops, name, conn):
        s = self.dests[name]
        try:
            p = ops.call(conn, "progress", {"job": s["job"]})
            un = [x for x in p.get("stages") or [] if x["step"] == "unpack" and x["batches"]]
            s["pct"] = round(100 * sum(x["batches_done"] for x in un) / max(sum(x["batches"] for x in un), 1)) if un else s["pct"]
            s["msg"] = ((p.get("log") or [""])[-1] or "")[:160]
            state = job_state(p, s["job"], s.get("started"))
            if state not in FINAL:
                return
            # this job's own report, not just the newest one (audit M6)
            rep = next((x for x in p.get("reports") or [] if x.get("ACTION") == "install" and x.get("JOB")
                        and str(s["job"]).upper().endswith(str(x["JOB"]).upper())), None)
            v = self.verify(ops, conn) if state == "DONE" else None
            ok = state == "DONE" and v["files_ok"] and v["own_pack"]
            s.update(step="done" if ok else "failed", pct=100 if ok else s["pct"], verify=v,
                     msg=f"{state}; report {(rep or {}).get('STATE') or 'none'}"
                         + ("" if not v else f"; files {'ok' if v['files_ok'] else 'differ'}; "
                                             f"own pack {'kept' if v['own_pack'] else 'missing'}"))
            self.note(f"{name}: {s['msg']}")
        except Exception as e:
            s.update(step="failed", msg=str(e).splitlines()[0][:300])
            self.note(f"{name}: {s['msg']}")

    def resume(self):
        """Watch failed destinations that have a job again (for example after a wrong GONE); new grace period."""
        again = [d for d, s in self.dests.items() if s["step"] == "failed" and s["job"]]
        for d in again:
            self.dests[d].update(step="unpack", started=time.time(), msg="watching the job again")
        if again:
            self.phase, self.error = "install", None
            self.note(f"Watching {len(again)} jobs again.")
        return again

    def verify(self, ops, conn):
        """Files and GB per stage against the pack, and the kept pack copy (future source, no repack)."""
        bad = []
        for db in self.dbs:
            got = ops.call(conn, "stage_counts", {"db": db})
            bad += fleet.plan_stages([x for x in self.stages if x["stage"].startswith(db + ".")], got.get("stages"))[0]
        own = pack_of(ops, conn)
        return {"files_ok": not bad, "differ": bad, "own_pack": covers(own, self.dbs),
                "own_pack_version": (own or {}).get("version")}
