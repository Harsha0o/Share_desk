"""Shared helpers for snowflake-db-migration-pack and -unpack.
The same file is kept in both skills, so each skill works alone. Keep the two copies equal."""
import hashlib, os, shutil, subprocess, sys, tempfile, time

from snowflake.snowpark import Session

CHUNK = 8 * 1024 * 1024  # default BINARY limit; no large-object driver needed
BULK_PARTS = 64  # parts per Parquet file for COPY INTO (~512 MB)
PACK_DB = "MIGRATION_PACK"
PACK_TABLE = f"{PACK_DB}.CORE.CHUNKS"
PACK_SHARE = "MIG_PACK"
SPOOL = f"@{PACK_DB}.CORE.SPOOL"
JOB_STAGE = f"{PACK_DB}.CORE.JOBS"
MARKER = "migrated by snowflake-db-migration"
# Create order on the target. Later passes retry what failed, so this only has to be roughly right.
TYPE_ORDER = ["SEQUENCE", "FILE_FORMAT", "TAG", "POLICY", "TABLE", "STAGE", "FUNCTION", "PROCEDURE", "VIEW",
              "DYNAMIC_TABLE", "SEMANTIC_VIEW", "STREAM", "PIPE", "ALERT", "TASK", "STREAMLIT"]

# Pack format 2: stage files are turned into BINARY rows inside the warehouse by a Python UDTF.
# Measured 18-Nov-2026 (317 files, 47.85 GB): pack 487 MB/s and unpack 136 MB/s on a Medium warehouse.
FORMAT = 2
BLOBS = f"{PACK_DB}.CORE.BLOBS"  # file parts: transient, one meta row (PART_NO = -1) per file with its SHA-256
FILES = f"{PACK_DB}.CORE.FILES"  # one row per file with its batch; replaces the per-file list in manifest.json
PROGRESS = f"{PACK_DB}.CORE.PROGRESS"  # done batches on this account, so a re-run continues
IMAGE_STAGE = f"{PACK_DB}.CORE.IMAGES"  # docker save tars before they are packed
IMAGE_KEY = IMAGE_STAGE  # STAGE_KEY of image tars in FILES and BLOBS
PART = 48 * 1024 * 1024  # BINARY values may be up to 64 MB; the column is declared BINARY(67108864)
BATCH_BYTES = 6 * 10**9  # one COPY FILES of 47 GB failed with an internal error; 6 GB batches worked
BATCH_FILES = 2000
BUCKETS = 128  # PARTITION BY buckets: the warehouse runs the partitions in parallel (128 used in the 18-Nov test)
PACK_GROUP_BYTES = 48 * 10**9  # pack runs many batches in one INSERT: 6 GB batches alone left the warehouse idle
PACK_GROUP_FILES = 20000
COPY_FILES_MAX = 5 * 10**9  # COPY FILES does not copy larger files; those use the client path
MIG_WH = "MIGRATION_WH"
WH_SIZES = ["XSMALL", "SMALL", "MEDIUM", "LARGE", "XLARGE", "XXLARGE", "XXXLARGE", "X4LARGE"]
t0 = time.time()


LOG_HOOK = None  # set by an app to receive log lines (the console masks secrets before showing them)


def log(msg):
    line = f"[{time.time() - t0:8.1f}s] {msg}"
    print(line, flush=True)
    if LOG_HOOK:
        LOG_HOOK(line)


def session_from(url, user, password=None, passcode=None, token=None, warehouse="COMPUTE_WH"):
    """Session from an account URL (https://<org>-<acct>.snowflakecomputing.com) and a password (+ MFA passcode)
    or a programmatic access token. Nothing is written to disk."""
    host = url.strip().split("://")[-1].split("/")[0]
    account = host.split(".snowflakecomputing.com")[0]
    cfg = {"account": account, "user": user.strip()}
    if token:
        cfg["password"] = token.strip()  # a PAT is accepted in place of the password
    else:
        cfg["password"] = password
        if passcode:
            cfg.update(passcode=passcode.strip(), authenticator="username_password_mfa")
    s = Session.builder.configs(cfg).create()
    run(s, "USE ROLE ACCOUNTADMIN")
    run(s, f"USE WAREHOUSE {warehouse}")
    return s


def get_session(connection, warehouse):
    if connection:
        s = Session.builder.config("connection_name", connection).create()
    else:  # inside an ML job (--submit): the job's own token session
        s = Session.builder.getOrCreate()
    run(s, "USE ROLE ACCOUNTADMIN")
    run(s, f"USE WAREHOUSE {warehouse}")
    return s


def run(s, sql, params=None):
    return s.sql(sql, params=params).collect()


def q(name):
    return '"' + name.replace('"', '""') + '"'


def fqn(*parts):
    return ".".join(q(p) for p in parts)


def lit(value):
    """SQL string literal for statements that cannot take bind parameters (COPY FILES, stage references)."""
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


def share_name(db):
    return f"MIG_{db}".upper()


def ensure_pack_db(s):
    run(s, f"CREATE DATABASE IF NOT EXISTS {PACK_DB} COMMENT = '{MARKER}'")
    run(s, f"CREATE SCHEMA IF NOT EXISTS {PACK_DB}.CORE")
    run(s, f"CREATE STAGE IF NOT EXISTS {SPOOL[1:]} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')")
    run(s, f"CREATE STAGE IF NOT EXISTS {JOB_STAGE} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')")


def ensure_pack_table(s):
    ensure_pack_db(s)
    run(s, f"CREATE TABLE IF NOT EXISTS {PACK_TABLE} (PATH STRING, PART_NO INT, TOTAL_PARTS INT, "
           "FILE_SIZE NUMBER(38,0), DATA BINARY)")


def put_bytes(s, path, data):
    """Small payloads (DDL, manifest): bound INSERTs keep the BINARY type."""
    run(s, f"DELETE FROM {PACK_TABLE} WHERE PATH = ?", [path])
    total = max(1, (len(data) + CHUNK - 1) // CHUNK)
    for part in range(total):
        run(s, f"INSERT INTO {PACK_TABLE} (PATH, PART_NO, TOTAL_PARTS, FILE_SIZE, DATA) VALUES (?, ?, ?, ?, ?)",
            [path, part, total, len(data), data[part * CHUNK:(part + 1) * CHUNK]])


def put_stream(s, path, stream, size):
    """Large files: one COPY INTO per ~512 MB Parquet file instead of one INSERT per 8 MB part."""
    import pyarrow as pa, pyarrow.parquet as pq
    run(s, f"DELETE FROM {PACK_TABLE} WHERE PATH = ?", [path])
    total = max(1, (size + CHUNK - 1) // CHUNK)
    part = 0
    with tempfile.TemporaryDirectory() as tmp:
        while part < total:
            rows = []
            while len(rows) < BULK_PARTS and part < total:
                rows.append(stream.read(CHUNK) if size else b"")
                part += 1
            local = os.path.join(tmp, f"p{part}.parquet")
            n = len(rows)
            pq.write_table(pa.table({"PATH": pa.array([path] * n, pa.string()),
                                     "PART_NO": pa.array(range(part - n, part), pa.int64()),
                                     "TOTAL_PARTS": pa.array([total] * n, pa.int64()),
                                     "FILE_SIZE": pa.array([size] * n, pa.int64()),
                                     "DATA": pa.array(rows, pa.binary())}), local, compression="none")
            s.file.put(local, f"{SPOOL}/", auto_compress=False, overwrite=True)
            os.remove(local)
            run(s, f"COPY INTO {PACK_TABLE} FROM {SPOOL}/p{part}.parquet FILE_FORMAT = (TYPE = PARQUET "
                   "BINARY_AS_TEXT = FALSE) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE PURGE = TRUE")
    got = run(s, f"SELECT COUNT(*) N, COALESCE(SUM(LENGTH(DATA)), 0) B FROM {PACK_TABLE} WHERE PATH = ?", [path])[0]
    if got["N"] != total or got["B"] != size:
        raise RuntimeError(f"pack check failed for {path}: parts {got['N']}/{total}, bytes {got['B']}/{size}")


def complete_paths(s, table):
    """PATH -> FILE_SIZE for files whose parts are all present."""
    rows = run(s, f"SELECT PATH, COUNT(*) N, MAX(TOTAL_PARTS) T, COALESCE(SUM(LENGTH(DATA)), 0) B, "
                  f"MAX(FILE_SIZE) S FROM {table} GROUP BY PATH")
    return {r["PATH"]: r["S"] for r in rows if r["N"] == r["T"] and r["B"] == r["S"]}


def read_to_file(s, table, path, out):
    rows = s.sql(f"SELECT PART_NO, DATA FROM {table} WHERE PATH = ? ORDER BY PART_NO",
                 params=[path]).to_local_iterator()
    expect = 0
    with open(out, "wb") as f:
        for r in rows:
            if r["PART_NO"] != expect:
                raise RuntimeError(f"{path}: expected part {expect}, got {r['PART_NO']}")
            f.write(r["DATA"])
            expect += 1


def read_bytes(s, table, path):
    return b"".join(r["DATA"] for r in run(s, f"SELECT DATA FROM {table} WHERE PATH = ? ORDER BY PART_NO", [path]))


def submit(s, script, args, pool, here=None):
    """Run this script again as an ML job inside Snowflake, so the laptop can be closed. here: folder with the
    script (default: this folder)."""
    from snowflake.ml import jobs
    ensure_pack_db(s)
    run(s, f"USE SCHEMA {PACK_DB}.CORE")  # job registration needs a current database
    here = here or os.path.dirname(os.path.abspath(__file__))
    job = jobs.submit_directory(here, pool, entrypoint=script, args=args, stage_name=JOB_STAGE, session=s)
    log(f"submitted ML job {job.id} on {pool}. Logs: SELECT SYSTEM$GET_SERVICE_LOGS('{job.id}', 0, 'main');")
    return job


def job_args(argv):
    """Arguments for the in-Snowflake run: no --submit, no --connection (the job uses its own token)."""
    out, skip = [], False
    for a in argv:
        if skip:
            skip = False
        elif a == "--submit":
            pass
        elif a == "--connection":
            skip = True
        elif not a.startswith("--connection="):
            out.append(a)
    return out


def die(msg):
    sys.exit(f"ERROR: {msg}")


# ---------------------------------------------------------------------------------------------------------------
# Pack format 2 helpers
# ---------------------------------------------------------------------------------------------------------------

def use_size(s, size):
    """Run on an own warehouse of the requested size; the user's warehouses are never resized."""
    size = size.upper().replace("-", "")
    if size not in WH_SIZES:
        die(f"--size {size}: use one of {WH_SIZES}")
    run(s, f"CREATE WAREHOUSE IF NOT EXISTS {MIG_WH} WAREHOUSE_SIZE = {size} AUTO_SUSPEND = 60 AUTO_RESUME = TRUE "
           f"INITIALLY_SUSPENDED = TRUE COMMENT = '{MARKER}'")
    run(s, f"ALTER WAREHOUSE {MIG_WH} SET WAREHOUSE_SIZE = {size}")
    run(s, f"USE WAREHOUSE {MIG_WH}")
    log(f"using warehouse {MIG_WH} ({size}); suspend it or drop it after the run")


def ensure_v2_tables(s):
    ensure_pack_db(s)
    run(s, f"CREATE TRANSIENT TABLE IF NOT EXISTS {BLOBS} (STAGE_KEY STRING, BATCH_ID INT, PATH STRING, PART_NO INT, "
           "TOTAL_PARTS INT, FILE_SIZE NUMBER(38,0), CODEC STRING, RAW_LEN NUMBER(38,0), SHA256 STRING, "
           "DATA BINARY(67108864)) DATA_RETENTION_TIME_IN_DAYS = 0")
    run(s, f"CREATE TRANSIENT TABLE IF NOT EXISTS {FILES} (STAGE_KEY STRING, KIND STRING, REL_PATH STRING, "
           "SIZE NUMBER(38,0), BATCH_ID INT, BUCKET INT, SHA256 STRING) DATA_RETENTION_TIME_IN_DAYS = 0")
    run(s, f"CREATE TRANSIENT TABLE IF NOT EXISTS {PROGRESS} (STEP STRING, STAGE_KEY STRING, BATCH_ID INT, FILES INT, "
           "BYTES NUMBER(38,0), SECONDS FLOAT, ENDED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()) "
           "DATA_RETENTION_TIME_IN_DAYS = 0")
    run(s, f"CREATE STAGE IF NOT EXISTS {IMAGE_STAGE} ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')")


# Source side. Reads one stage file in a stream inside the warehouse, emits 48 MiB parts (zstd when it saves at
# least 5%, else raw) and one meta row with the SHA-256 of the original bytes. Same logic as the 18-Nov test.
PACK_UDTF = f"""CREATE OR REPLACE FUNCTION {PACK_DB}.CORE.FILE_TO_BINARY(URL STRING, PATH STRING, SIZE NUMBER, CODEC STRING,
    BATCH INT)
RETURNS TABLE (BATCH_ID INT, PATH STRING, PART_NO INT, TOTAL_PARTS INT, FILE_SIZE NUMBER, CODEC STRING, RAW_LEN NUMBER,
               SHA256 STRING, DATA BINARY)
LANGUAGE PYTHON VOLATILE RUNTIME_VERSION = '3.12'
PACKAGES = ('snowflake-snowpark-python', 'zstandard')
HANDLER = 'Pack'
AS $$
import hashlib
from snowflake.snowpark.files import SnowflakeFile

PART = {PART}


def read_full(f, n):
    out, left = [], n
    while left > 0:
        b = f.read(left)
        if not b:
            break
        out.append(b)
        left -= len(b)
    return b"".join(out)


class Pack:
    def process(self, url, path, size, codec, batch):
        size = int(size)
        total = max(1, -(-size // PART))
        zc = None
        if codec == "zstd":
            import zstandard
            zc = zstandard.ZstdCompressor(level=3)
        h, n, got = hashlib.sha256(), 0, 0
        with SnowflakeFile.open(url, "rb") as f:
            while n < total:
                buf = read_full(f, PART)
                h.update(buf)
                got += len(buf)
                data, c = buf, "raw"
                if zc is not None and buf:
                    z = zc.compress(buf)
                    if len(z) < 0.95 * len(buf):
                        data, c = z, "zstd"
                yield (batch, path, n, total, size, c, len(buf), None, data)
                n += 1
            if f.read(1):
                raise ValueError(f"{{path}}: file is larger than its listed size {{size}}")
        if got != size:
            raise ValueError(f"{{path}}: read {{got}} bytes, expected {{size}}")
        yield (batch, path, -1, total, size, "meta", got, h.hexdigest(), None)
$$"""

# Target side. Rows of one file arrive ordered by PART_NO (meta row -1 first). Rebuilds the file, checks part order,
# sizes and the SHA-256, and returns it for COPY FILES. Any mismatch fails the statement, so the batch is not done.
UNPACK_UDTF = f"""CREATE OR REPLACE FUNCTION {PACK_DB}.CORE.BINARY_TO_FILE(PATH STRING, PART_NO INT, TOTAL_PARTS INT,
    FILE_SIZE NUMBER, CODEC STRING, RAW_LEN NUMBER, SHA256 STRING, DATA BINARY)
RETURNS TABLE (F STRING, PATH STRING, FILE_SIZE NUMBER, SHA256 STRING)
LANGUAGE PYTHON VOLATILE RUNTIME_VERSION = '3.12'
PACKAGES = ('snowflake-snowpark-python', 'zstandard')
HANDLER = 'Unpack'
AS $$
import hashlib
from snowflake.snowpark.files import SnowflakeFile


class Unpack:
    def __init__(self):
        self.out, self.h, self.n, self.got = None, hashlib.sha256(), 0, 0
        self.path = self.size = self.total = self.expect = self.zd = None

    def process(self, path, part_no, total_parts, file_size, codec, raw_len, sha256, data):
        if part_no == -1:
            self.expect = sha256
            return
        if self.out is None:
            self.out = SnowflakeFile.open_new_result("wb")
            self.path, self.size, self.total = path, int(file_size), int(total_parts)
        if part_no != self.n:
            raise ValueError(f"{{path}}: expected part {{self.n}}, got {{part_no}}")
        if codec == "zstd":
            if self.zd is None:
                import zstandard
                self.zd = zstandard.ZstdDecompressor()
            buf = self.zd.decompress(data, max_output_size=int(raw_len))
        else:
            buf = data or b""
        if len(buf) != int(raw_len):
            raise ValueError(f"{{path}}: part {{part_no}} is {{len(buf)}} bytes, expected {{raw_len}}")
        self.h.update(buf)
        self.out.write(buf)
        self.got += len(buf)
        self.n += 1

    def end_partition(self):
        if self.out is None:
            return
        if self.n != self.total or self.got != self.size:
            raise ValueError(f"{{self.path}}: {{self.n}}/{{self.total}} parts, {{self.got}}/{{self.size}} bytes")
        sha = self.h.hexdigest()
        if sha != self.expect:
            raise ValueError(f"{{self.path}}: SHA-256 {{sha}} does not match the source {{self.expect}}")
        yield (self.out, self.path, self.size, sha)
$$"""

# Target side, --verify full: re-reads a stage file and returns its size and SHA-256.
HASH_UDTF = f"""CREATE OR REPLACE FUNCTION {PACK_DB}.CORE.FILE_SHA256(URL STRING, PATH STRING)
RETURNS TABLE (PATH STRING, BYTES NUMBER, SHA256 STRING)
LANGUAGE PYTHON VOLATILE RUNTIME_VERSION = '3.12'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'H'
AS $$
import hashlib
from snowflake.snowpark.files import SnowflakeFile


class H:
    def process(self, url, path):
        h, n = hashlib.sha256(), 0
        with SnowflakeFile.open(url, "rb") as f:
            while True:
                b = f.read(8 * 1024 * 1024)
                if not b:
                    break
                h.update(b)
                n += len(b)
        yield (path, n, h.hexdigest())
$$"""


def list_query_id(s, stage_ref):
    """Run LIST without fetching the rows to the client (a stage can hold ~1M files); returns the query id for
    RESULT_SCAN. Row names look like '<stage name>/<relative path>'."""
    cur = s.connection.cursor()
    try:
        cur.execute(f"LIST {stage_ref}")
        return cur.sfqid
    finally:
        cur.close()


def done_batches(s, step, key):
    rows = run(s, f"SELECT DISTINCT BATCH_ID FROM {PROGRESS} WHERE STEP = ? AND STAGE_KEY = ?", [step, key])
    return {r["BATCH_ID"] for r in rows}


def mark_done(s, step, key, batch, files, nbytes, seconds):
    run(s, f"INSERT INTO {PROGRESS} (STEP, STAGE_KEY, BATCH_ID, FILES, BYTES, SECONDS) VALUES (?, ?, ?, ?, ?, ?)",
        [step, key, batch, files, nbytes, seconds])


def blob_to_local(s, blobs, key, path, out):
    """Client path (files over the COPY FILES limit, image tars): rebuild one file from its parts, check the
    SHA-256 and size. Returns the SHA-256."""
    rows = s.sql(f"SELECT PART_NO, FILE_SIZE, CODEC, RAW_LEN, SHA256, DATA FROM {blobs} "
                 "WHERE STAGE_KEY = ? AND PATH = ? ORDER BY PART_NO", params=[key, path]).to_local_iterator()
    h, expect, size, n, got, zd = hashlib.sha256(), None, None, 0, 0, None
    with open(out, "wb") as f:
        for r in rows:
            if r["PART_NO"] == -1:
                expect, size = r["SHA256"], int(r["FILE_SIZE"])
                continue
            if r["PART_NO"] != n:
                raise RuntimeError(f"{path}: expected part {n}, got {r['PART_NO']}")
            data = r["DATA"] or b""
            if r["CODEC"] == "zstd":
                if zd is None:
                    import zstandard
                    zd = zstandard.ZstdDecompressor()
                data = zd.decompress(data, max_output_size=int(r["RAW_LEN"]))
            h.update(data)
            f.write(data)
            got += len(data)
            n += 1
    sha = h.hexdigest()
    if expect is None or sha != expect or got != size:
        raise RuntimeError(f"{path}: rebuilt {got} bytes, SHA-256 {sha}; source {size} bytes, {expect}")
    return sha


def docker(*args, input_text=None):
    """Run the Docker CLI; image migration needs Docker on the machine that runs pack or unpack."""
    if not shutil.which("docker"):
        die("image migration needs the Docker CLI on this machine (it cannot run inside --submit jobs)")
    p = subprocess.run(["docker", *args], input=input_text, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args[:2])} failed: {(p.stderr or p.stdout).strip()[:300]}")
    return p.stdout.strip()


def docker_login(host, user, pat_env):
    """Log in to a Snowflake image registry with a programmatic access token read from an environment variable.
    The token is passed on stdin and is never logged or written."""
    token = os.environ.get(pat_env)
    if not token:
        die(f"set environment variable {pat_env} to a programmatic access token for {host}")
    docker("login", host, "--username", user, "--password-stdin", input_text=token)
