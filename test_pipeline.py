"""Offline tests for pipeline.py with a fake engine (no Snowflake). Run: python -m pytest test_pipeline.py -q"""
import pipeline

STAGES = [{"stage": "DB1.S.ST", "state": "complete", "files": 3, "gb": 1.5}]


def status_with_pack(acct, dbs=("DB1",), stages=STAGES):
    return {"me": {"account": acct, "region": "AWS_US_WEST_2"}, "pack": {"version": "v1", "databases": list(dbs)},
            "stages": [dict(x) for x in stages], "shares": {}}


class FakeOps:
    def __init__(self, packed=False, source_busy=False, bad_dest=None, gone=None):
        self.packed, self.source_busy, self.bad_dest, self.gone = packed, source_busy, bad_dest, gone
        self.calls, self.pack_polls, self.engine_updates = [], 0, []

    def call(self, conn, action, args=None):
        self.calls.append((conn, action, args))
        if action == "progress" and not (args or {}).get("job"):
            busy = conn == "SRC" and self.source_busy
            return {"jobs": [{"name": "J0", "status": "RUNNING"}] if busy else []}
        if action == "publish":
            return {"packed": True, "job": "PACKJOB"} if self.packed else {"packed": False, "pack_version": "v1",
                                                                             "added": ["x"], "errors": []}
        if action == "status":
            return status_with_pack(conn)
        if action == "install":
            if conn == self.bad_dest:
                raise RuntimeError("ValueError: mount failed")
            return {"job": f"JOB_{conn}", "version": "v1"}
        if action == "progress":
            if args["job"] == "PACKJOB":
                self.pack_polls += 1
                return {"status": [{"status": "DONE" if self.pack_polls > 1 else "RUNNING"}],
                        "stages": [{"step": "pack", "batches": 4, "batches_done": 2}]}
            if conn == self.gone:
                return {"status": "service does not exist"}
            return {"status": [{"status": "DONE"}], "stages": [{"step": "unpack", "batches": 2, "batches_done": 2}],
                    "reports": [{"ACTION": "install", "JOB": args["job"], "STATE": "done"}]}
        if action == "stage_counts":
            return {"exists": True, "stages": [{"stage": "DB1.S.ST", "files": 3, "gb": 1.5}]}
        raise AssertionError(action)

    def engine_state(self, conn):
        return {"engine": True, "version": None if conn == "D2" else "x", "current": conn != "D2"}

    def install_engine(self, conn):
        self.engine_updates.append(conn)
        return {"version": "new"}


ACC = {"SRC": "O.SRC", "D1": "O.D1", "D2": "O.D2"}
CONNS = {k: k for k in ACC}


def run_all(ops, dests=("D1", "D2"), rounds=5):
    r = pipeline.Run("SRC", ["DB1"], list(dests), {}).start(ops, CONNS, ACC)
    for _ in range(rounds):
        if r.finished():
            break
        r.tick(ops, CONNS)
    return r


def test_existing_pack_is_reused_no_pack_job():
    ops = FakeOps(packed=False)
    r = run_all(ops)
    assert r.phase == "done" and not r.repacked and r.pack_job is None
    assert all(s["step"] == "done" and s["verify"]["own_pack"] for s in r.dests.values())
    pub = [a for _, act, a in ops.calls if act == "publish"][0]
    assert pub["targets"] == ["O.D1", "O.D2"] and pub["dbs"] == ["DB1"]


def test_pack_when_needed_then_install():
    ops = FakeOps(packed=True)
    r = pipeline.Run("SRC", ["DB1"], ["D1"], {}).start(ops, CONNS, ACC)
    assert r.phase == "pack"
    r.tick(ops, CONNS)
    assert r.phase == "pack" and r.pack_pct == 50
    for _ in range(3):
        r.tick(ops, CONNS)
    assert r.phase == "done" and r.repacked


def test_install_keeps_pack_and_uses_source_account():
    ops = FakeOps()
    run_all(ops)
    inst = [a for _, act, a in ops.calls if act == "install"]
    assert inst and all(a["keep_pack"] and a["source"] == "O.SRC" for a in inst)


def test_source_lock_blocks_start():
    ops = FakeOps(source_busy=True)
    r = pipeline.Run("SRC", ["DB1"], ["D1"], {}).start(ops, CONNS, ACC)
    assert r.phase == "failed" and "running job" in r.error
    assert not [1 for _, act, _ in ops.calls if act == "publish"]


def test_one_failed_destination_does_not_block_others():
    r = run_all(FakeOps(bad_dest="D1"))
    assert r.dests["D1"]["step"] == "failed" and r.dests["D2"]["step"] == "done"
    assert r.phase == "failed" and "1 of 2" in r.error


def test_dropped_job_is_final_only_after_grace():
    ops = FakeOps(gone="D2")
    r = pipeline.Run("SRC", ["DB1"], ["D1", "D2"], {}).start(ops, CONNS, ACC)
    r.tick(ops, CONNS)
    assert r.dests["D2"]["step"] == "unpack"  # fresh job without status: PENDING, not GONE
    r.dests["D2"]["started"] = 0  # grace period over
    r.tick(ops, CONNS)
    assert r.dests["D2"]["step"] == "failed" and "GONE" in r.dests["D2"]["msg"]
    assert r.finished()
    assert pipeline.Run.resume(r) == ["D2"] and r.phase == "install"


def test_job_listed_in_show_job_services_counts():
    p = {"status": "not ready", "jobs": [{"name": "ENGINE_JOB_X", "status": "RUNNING"}]}
    assert pipeline.job_state(p, "SHARE_ENGINE.CORE.ENGINE_JOB_X") == "RUNNING"


def test_unknown_engine_version_is_updated():
    ops = FakeOps()
    run_all(ops)
    assert ops.engine_updates == ["D2"]


def test_covers_and_sse_filter():
    p = pipeline.pack_of(FakeOps(), "SRC")
    assert pipeline.covers(p, ["DB1"]) and not pipeline.covers(p, ["DB1", "DB2"])
    p["stages"] += [{"stage": "DB1.S.ST_SSE", "state": "complete", "files": 3, "gb": 1.5}]
    assert [x["stage"] for x in pipeline.src_stages(p, ["DB1"])] == ["DB1.S.ST"]
