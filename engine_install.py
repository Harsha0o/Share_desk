"""Installs or updates the share engine in one account from the bundled files in ./engine (no laptop scripts).
Used by the app (Move tab) and by snowflake/share_engine/load_code.py, so both make the same code version.
Needs a login whose role may create databases and procedures (ACCOUNTADMIN)."""
import hashlib
from pathlib import Path

BUNDLE = Path(__file__).parent / "engine"
PROC = "SHARE_ENGINE.CORE.ENGINE_APP(VARCHAR, VARIANT)"


def statements(text):
    """Split a plain DDL file on ';' at line end. The procedure file is one statement (its body has ';')."""
    return [x.strip() for x in text.split(";\n") if x.strip() and not all(
        l.strip().startswith("--") or not l.strip() for l in x.splitlines())]


def bundle_rows():
    """CODE rows in a fixed order: pack/*.py, unpack/*.py, engine_job.py, ddl/*.sql. Returns (rows, version)."""
    rows = []
    for sub in ("pack", "unpack"):
        for f in sorted((BUNDLE / sub).glob("*.py")):
            rows.append((f"{sub}/{f.name}", f.read_text(encoding="utf-8")))
    rows.append(("engine_job.py", (BUNDLE / "engine_job.py").read_text(encoding="utf-8")))
    for f in ("01_objects.sql", "02_engine_proc.sql"):
        rows.append((f"ddl/{f}", (BUNDLE / f).read_text(encoding="utf-8")))
    if len(rows) < 5:
        raise FileNotFoundError(f"engine bundle incomplete in {BUNDLE}; run snowflake/share_engine/bundle.py")
    return rows, hashlib.sha256("".join(b for _, b in rows).encode()).hexdigest()[:12]


def installed(cur):
    """{'engine': bool, 'version': str|None} for the account of this cursor (version needs read access on CODE)."""
    try:
        ready = bool(cur.execute("SHOW PROCEDURES LIKE 'ENGINE_APP' IN SCHEMA SHARE_ENGINE.CORE").fetchall())
    except Exception:
        return {"engine": False, "version": None}
    try:
        v = cur.execute("SELECT MAX(VERSION) FROM SHARE_ENGINE.CORE.CODE").fetchone()[0]
    except Exception:
        v = None
    return {"engine": ready, "version": v}


def install(cur):
    """Create SHARE_ENGINE objects, load CODE, create ENGINE (caller's rights) and ENGINE_APP (owner's rights).
    Safe to re-run: it is also the update. Returns the installed version."""
    rows, version = bundle_rows()
    for st in statements((BUNDLE / "01_objects.sql").read_text(encoding="utf-8")):
        cur.execute(st)
    cur.execute("DELETE FROM SHARE_ENGINE.CORE.CODE")
    cur.executemany("INSERT INTO SHARE_ENGINE.CORE.CODE (NAME, BODY, VERSION) VALUES (%s, %s, %s)",
                    [(n, b, version) for n, b in rows])
    proc = (BUNDLE / "02_engine_proc.sql").read_text(encoding="utf-8").strip().rstrip(";")
    cur.execute(proc)
    # ENGINE_APP: same code with owner's rights, so a least-privilege app role can call only this procedure
    cur.execute(proc.replace("SHARE_ENGINE.CORE.ENGINE(", "SHARE_ENGINE.CORE.ENGINE_APP(", 1)
                    .replace("EXECUTE AS CALLER", "EXECUTE AS OWNER", 1))
    try:  # CREATE OR REPLACE drops grants; the app role (if it exists) needs USAGE again
        cur.execute(f"GRANT USAGE ON PROCEDURE {PROC} TO ROLE SHARE_ENGINE_APP")
    except Exception:
        pass  # no app role in this account
    n = cur.execute("SELECT COUNT(*) FROM SHARE_ENGINE.CORE.CODE").fetchone()[0]
    return {"version": version, "code_rows": n}
