"""Share Desk (Streamlit; local or Streamlit Community Cloud). One page, four steps: source, destinations, pack,
run. Pack once in the source, share, unpack in every destination and keep the pack there, so a destination can be
the next source without a new pack. Logins live in this browser session only."""
import time
from pathlib import Path

import snowflake.connector
import streamlit as st
from cryptography.hazmat.primitives import serialization

import pipeline
from ui import parts as P

UI = Path(__file__).parent / "ui"
st.set_page_config(page_title="Share Desk", page_icon=":material/move_up:", layout="wide")
st.html(f"<style>{(UI / 'desk.css').read_text(encoding='utf-8')}</style>")
S = st.session_state
for k, v in {"conns": {}, "live": {}, "info": {}, "dests": [], "dbs": [], "step": 1}.items():
    S.setdefault(k, v)
OPS = pipeline.Ops()
SIZES = ["XSMALL", "SMALL", "MEDIUM", "LARGE", "XLARGE"]
STEPS = ["Source", "Destinations", "Pack", "Run"]


# ------------------------------------------------------------------ access (audit H5)
def allowed():
    try:
        emails = [e.lower() for e in (st.secrets.get("access", {}).get("emails") or [])]
    except Exception:  # no secrets file: local use
        return True
    return not emails or str(getattr(st.user, "email", "") or "").lower() in emails


if not allowed():
    st.error("You are not on the access list of this app.")
    st.stop()


# ------------------------------------------------------------------ connections
def clean_name(text):
    return "".join(ch if ch.isalnum() else "_" for ch in str(text or "").strip()).strip("_").upper()[:40]


def open_conn(a):
    kw = {"account": a["account"].replace(".", "-"), "user": a["user"], "role": a.get("role") or "ACCOUNTADMIN",
          "warehouse": a.get("warehouse") or "COMPUTE_WH", "login_timeout": 60, "client_session_keep_alive": True}
    auth = a.get("auth", "password")
    if auth == "key pair":
        pw = a.get("key_passphrase") or None
        key = serialization.load_pem_private_key(a["private_key"].encode(), pw.encode() if pw else None)
        kw["private_key"] = key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8,
                                              serialization.NoEncryption())
    elif auth == "pat":
        kw.update(authenticator="PROGRAMMATIC_ACCESS_TOKEN", token=a["token"])
    else:
        kw["password"] = a["password"]
        if a.get("passcode"):
            kw.update(passcode=a["passcode"], authenticator="username_password_mfa")
    return snowflake.connector.connect(**kw)


def conn(name):
    if name not in S.live:
        S.live[name] = open_conn(S.conns[name])
    return S.live[name]


def check(name, tries=2):
    """Login, then account, region and engine state. A first read with an empty region is retried on a new
    session (CSV sign-ins showed region None until 'Check again'; cause not confirmed)."""
    err = None
    for _ in range(tries):
        try:
            who = OPS.whoami(conn(name))
            if not who.get("region"):
                raise RuntimeError("region not readable yet")
            S.info[name] = {**who, "engine": OPS.engine_state(conn(name)), "error": None}
            return S.info[name]
        except Exception as e:
            err = str(e).splitlines()[0][:200]
            c = S.live.pop(name, None)
            if c:
                try:
                    c.close()
                except Exception:
                    pass
            time.sleep(1)
    S.info[name] = {"error": err}
    return S.info[name]


def ok(name):
    i = S.info.get(name) or {}
    return bool(i.get("region")) and not i.get("error")


def login_block(acct, user, auth, secret, passcode, keyfile):
    a = pipeline.fleet.login_account(acct)
    if not a or not user.strip():
        raise ValueError("Account and user are needed.")
    b = {"account": a, "user": user.strip(), "auth": auth}
    if auth == "pat":
        b["token"] = secret
    elif auth == "key pair":
        if not keyfile:
            raise ValueError("Upload the private key.")
        b.update(private_key=keyfile.getvalue().decode(), key_passphrase=secret)
    else:
        b.update(password=secret, passcode=passcode.strip())
    return b


def login_form(key, label):
    """Returns the new connection name after a successful sign-in, else None."""
    with st.form(key, clear_on_submit=True):
        c1, c2 = st.columns(2)  # one columns() per row keeps the order on a narrow screen
        name = c1.text_input("Name", placeholder="PROLIM6")
        acct = c2.text_input("Account", placeholder="ORG-ACCOUNT or app.snowflake.com URL")
        c1, c2 = st.columns(2)
        user = c1.text_input("User")
        auth = c2.radio("Login", ["password", "pat", "key pair"], horizontal=True)
        c1, c2 = st.columns(2)
        secret = c1.text_input("Password / PAT / key passphrase", type="password")
        passcode = c2.text_input("MFA code (optional)")
        keyfile = st.file_uploader("Private key (.p8), key pair only", type=["p8", "pem"])
        if not st.form_submit_button(label, type="primary"):
            return None
        try:
            block = login_block(acct, user, auth, secret, passcode, keyfile)
        except ValueError as e:
            st.error(str(e))
            return None
        n = clean_name(name) or clean_name(block["account"])
        S.conns[n] = block
        S.live.pop(n, None)
        if check(n).get("error"):
            st.error(f"{n}: {S.info[n]['error']}")
            return None
        return n


def engine_ready(name):
    """True when the engine is current; else a warning and an install button."""
    e = (S.info.get(name) or {}).get("engine") or {}
    if e.get("current"):
        return True
    if st.button(f"Install / update engine in {name}", key=f"eng_{name}", type="primary"):
        with st.spinner("Installing engine ..."):
            try:
                OPS.install_engine(conn(name))
                check(name)
                st.rerun()
            except Exception as ex:
                st.error(str(ex).splitlines()[0][:300])
    return False


def goto(n):
    S.step = n
    st.rerun()


def section(n, title, summary):
    """Step header. Returns True when the step is open; a done step shows its summary and a Change button."""
    state = "done" if n < S.step else "cur" if n == S.step else "todo"
    with st.container():
        cols = st.columns([6, 1])
        cols[0].html(P.step_head(n, title, summary if state == "done" else "", state))
        if state == "done" and not (S.get("run") and not S.run.finished()) and cols[1].button("Change", key=f"chg_{n}"):
            goto(n)
    return state == "cur"


# ------------------------------------------------------------------ page
src = S.get("source")
if src and src in S.info and not ok(src):
    check(src)
for d in S.dests:  # accounts with no region yet (first CSV read) are checked again before they are drawn
    if d in S.conns and not ok(d) and not (S.info.get(d) or {}).get("error"):
        check(d)
sreg = (S.info.get(src) or {}).get("region")
ready = [d for d in S.dests if ok(d) and S.info[d]["region"] == sreg]
run = S.get("run")
if run is not None and not hasattr(run, "phase"):  # broken run object from a code reload
    S.pop("run")
    run = None
    st.html(P.BRAND)
    if src and ok(src):
        st.html(P.who(src, S.info[src]["account"], S.info[src]["region"]))
    st.html(P.steps_side(STEPS, S.step))
    st.caption("Logins stay in this browser tab only.")
    if st.button("Start over", use_container_width=True, disabled=bool(run and not run.finished())):
        for k in ("source", "dests", "dbs", "run", "packs", "pack_holder"):
            S.pop(k, None)
        S.step = 1
        st.rerun()

done_steps = S.step - 1 + (1 if run and run.phase == "done" else 0)
st.html(P.bar("Share Desk", "Pack once, share to many accounts, unpack everywhere, keep the pack.",
              f"Step {min(S.step, 4)} of 4 · {STEPS[min(S.step, 4) - 1]}"))
st.html(P.overall(done_steps, 4))

# 1 · Source ---------------------------------------------------------------------------------------------------
if section(1, "Source account", f"{src} · {(S.info.get(src) or {}).get('account', '')}" if src else ""):
    left, right = st.columns([1, 1])
    with left:
        t_form, t_csv = st.tabs(["Sign in", "From CSV"])
        with t_form:
            n = login_form("src_form", "Sign in as source")
        with t_csv:
            st.caption("Same CSV format as destinations. Only the row you pick is kept.")
            sup = st.file_uploader("Logins CSV", type="csv", key="src_csv", label_visibility="collapsed")
            if sup:
                blocks, problems = pipeline.fleet.logins_from_csv(sup)
                for p in problems:
                    st.warning(p)
                if blocks:
                    pick_row = st.selectbox("Account", list(blocks), key="src_csv_pick")
                    if st.button("Sign in as source", type="primary", key="src_csv_go"):
                        S.conns[pick_row] = blocks[pick_row]
                        S.live.pop(pick_row, None)
                        if check(pick_row).get("error"):
                            st.error(f"{pick_row}: {S.info[pick_row]['error']}")
                        else:
                            n = pick_row
        if n:
            S.source = n
            S.dests = [d for d in S.dests if d != n]
            S.pop("packs", None)
            st.rerun()
        known = [k for k in S.conns if ok(k)]
        if known:
            pick = st.selectbox("Or use a signed-in account", known, index=known.index(src) if src in known else 0)
            if st.button("Use as source"):
                S.source, S.dests = pick, [d for d in S.dests if d != pick]
                S.pop("packs", None)
                st.rerun()
    with right:
        if src and ok(src):
            i = S.info[src]
            e = i["engine"]
            st.html(P.head(src, f"{i['account']} · {i['region']}", ["d" if e.get("current") else "c", "", "", ""],
                           "Engine current" if e.get("current") else "Engine needs an update"))
            st.html(P.kv([("Account", i["account"]), ("Region", i["region"]), ("Role", i["role"]),
                          ("Engine", e.get("version") or "not installed")], "Source details"))
            if not e.get("current"):
                st.html(P.rule("The engine is old or missing. The run installs or updates it first. "
                               "You can also update it now."))
                engine_ready(src)
            if st.button("Next: destinations", type="primary"):
                goto(2)
        elif src:
            st.error((S.info.get(src) or {}).get("error") or "Not signed in.")
        else:
            st.html(P.empty("No source yet. Sign in on the left."))

# 2 · Destinations ---------------------------------------------------------------------------------------------
if section(2, "Destinations", f"{len(ready)} ready of {len(S.dests)}"):
    left, right = st.columns([1, 1.2])
    with left:
        tab_one, tab_csv = st.tabs(["Add one", "Upload CSV"])
        with tab_one:
            n = login_form("dst_form", "Add destination")
            if n and n != src and n not in S.dests:
                S.dests.append(n)
                st.rerun()
        with tab_csv:
            st.caption("Columns: label, url (or account), user, password [passcode] or token.")
            up = st.file_uploader("Logins CSV", type="csv", label_visibility="collapsed")
            if up and st.button("Sign in to all", type="primary"):
                blocks, problems = pipeline.fleet.logins_from_csv(up)
                for p in problems:
                    st.warning(p)
                bar = st.progress(0.0, text="Signing in ...")
                for k, (name, b) in enumerate(blocks.items(), 1):
                    S.conns[name] = b
                    S.live.pop(name, None)
                    check(name)
                    if name != src and name not in S.dests:
                        S.dests.append(name)
                    bar.progress(k / len(blocks), text=f"Signed in {k} of {len(blocks)}")
                st.rerun()
    with right:
        st.html(P.kpis([(len(S.dests), "Added"), (len(ready), "Ready"),
                        (sum(1 for d in S.dests if (S.info.get(d) or {}).get("error")), "Login failed"),
                        (sum(1 for d in S.dests if ok(d) and S.info[d]["region"] != sreg), "Other region")]))
        if not S.dests:
            st.html(P.empty("No destinations yet."))
        for d in list(S.dests):
            i = S.info.get(d) or {}
            if i.get("error"):
                tags, sub = P.tag("login failed", "bad"), i["error"]
            else:
                e = i.get("engine") or {}
                tags = P.tag("same region", "ok") if i.get("region") == sreg else P.tag(f"other region: {i.get('region')}", "bad")
                tags += P.tag("engine current", "ok") if e.get("current") else P.tag("engine updated at run", "warn")
                sub = f"{i.get('account')} · {i.get('region')}"
            c1, c2, c3 = st.columns([5, 1, 1])
            c1.html(P.item(d, sub, tags))
            if c2.button("Check", key=f"chk_{d}", help="Sign in again and read region and engine"):
                check(d)
                st.rerun()
            if c3.button("Remove", key=f"rm_{d}"):
                S.dests.remove(d)
                st.rerun()
        if st.button("Next: pack", type="primary", disabled=not ready):
            goto(3)

# 3 · Pack -----------------------------------------------------------------------------------------------------
def pack_summary():
    if run and run.dbs == S.dbs:
        return ", ".join(S.dbs) + (" · packed in this run" if run.repacked else " · existing pack reused")
    return ", ".join(S.dbs) + (" · existing pack reused" if pipeline.covers((S.get("packs") or {}).get(src), S.dbs)
                                 else " · packed at run")


if section(3, "Pack", pack_summary()):
    if "packs" not in S:
        holders = [n for n in [src] + S.dests if ok(n)]
        bar = st.progress(0.0, text="Reading packs ...")
        S.packs = {}
        for k, n in enumerate(holders, 1):
            try:
                S.packs[n] = pipeline.pack_of(OPS, conn(n))
            except Exception as e:
                S.packs[n] = {"error": str(e).splitlines()[0][:200]}
            bar.progress(k / len(holders), text=f"Read {k} of {len(holders)} accounts")
        bar.empty()
    left, right = st.columns([1.2, 1])
    with left:
        st.html(P.h3("Existing packs"))
        found = [(n, p) for n, p in S.packs.items() if p and not p.get("error")]
        for n, p in found:
            tags = P.tag("complete", "ok") if p["complete"] else P.tag(f"{len(p['not_complete'])} stages not complete", "warn")
            tags += P.tag(f"{p['files']} files · {p['gb']} GB") + P.tag(f"shared to {len(p['shared_to'])}")
            c1, c2 = st.columns([5, 1.4])
            c1.html(P.item(f"{n} · pack {p['version']}", "Databases: " + ", ".join(p["databases"]), tags,
                           current=S.get("pack_holder") == n))
            if p["complete"] and c2.button("Use", key=f"use_{n}", help=f"Make {n} the source and send its pack"):
                if n != src:  # the old source becomes a destination
                    S.dests = [d for d in S.dests if d != n] + ([src] if src not in S.dests else [])
                S.source, S.pack_holder, S.dbs = n, n, list(p["databases"])
                st.rerun()
        if not found:
            st.html(P.empty("No pack yet in the signed-in accounts."))
        if st.button("Read packs again"):
            S.pop("packs", None)
            st.rerun()
    with right:
        st.html(P.h3(f"Databases in {src}"))
        try:  # read once per source: each rerun of the page would call the engine again
            if S.get("catalog_of") != src:
                S.catalog = OPS.call(conn(src), "catalog", {})
                S.catalog_of = src
            opts = [d["database"] for d in S.catalog["databases"] if d["packable"]]
        except Exception as e:
            st.error(str(e).splitlines()[0][:300])
            opts = []
        chosen = st.multiselect("Databases", opts, default=[d for d in S.dbs if d in opts])
        if chosen != S.dbs:
            S.dbs, S.pack_holder = chosen, None
        if chosen:
            st.html(P.rule("A complete pack covers these databases: no new pack, only shares are added."
                           if pipeline.covers(S.packs.get(src), chosen) else
                           "These databases are not all in a complete pack: the run packs them once in the source."))
        if st.button("Next: run", type="primary", disabled=not chosen):
            goto(4)

# 4 · Run ------------------------------------------------------------------------------------------------------
if section(4, "Run", run.phase if run else ""):
    if not run or run.finished():
        c1, c2, c3 = st.columns(3)
        size = c1.selectbox("Warehouse size for jobs", SIZES, index=3)
        verify = c2.selectbox("Verify files", ["size", "full"])
        force = c3.checkbox("Write into existing databases", help="Objects with the same name are replaced.")
        st.html(P.rule(f"Source {src} · {len(S.dbs)} databases · {len(ready)} of {len(S.dests)} destinations ready."))
        if force:
            st.warning("Existing objects with the same name in the destinations are replaced. There is no backup.")
        if st.button("Start run", type="primary", disabled=not (S.dbs and ready)):
            names_ = [src] + ready
            with st.spinner("Starting ..."):
                try:
                    S.run = pipeline.Run(src, S.dbs, ready, {"size": size, "verify": verify, "force": force}).start(
                        OPS, {n: conn(n) for n in names_}, {n: S.info[n]["account"] for n in names_})
                except Exception as e:
                    st.error(str(e).splitlines()[0][:300])
            S.pop("packs", None)
            st.rerun()

    @st.fragment(run_every=15)
    def live():
        r = S.get("run")
        if r and type(r) is not pipeline.Run:  # made before a code reload: move its state onto the new class
            new = pipeline.Run.__new__(pipeline.Run)
            new.__dict__.update(r.__dict__)
            r = S.run = new
        if not r:
            st.html(P.empty("Press Start run."))
            return
        if not r.finished():
            try:
                r.tick(OPS, {n: conn(n) for n in [r.source] + list(r.dests)})
            except Exception as e:
                r.note("Poll error: " + str(e).splitlines()[0][:200])
        c = r.counts()
        n = len(r.dests)
        st.html(P.flow(P.flow_states(r)))
        st.html(P.kpis([(n, "Destinations"), (c["unpack"] + c["wait"], "Working"), (c["done"], "Done"), (c["failed"], "Failed")]))
        if r.error:
            st.error(r.error)
        pack_pct = 100 if r.phase != "pack" and (r.stages or not r.repacked) else r.pack_pct
        st.html(P.progress_row("Pack", "reused, no new pack" if not r.repacked else f"job {r.pack_job}", pack_pct,
                               "bad" if r.phase == "failed" and not r.stages else ""))
        dest_pct = round(sum(s["pct"] for s in r.dests.values()) / max(n, 1))
        st.html(P.progress_row("All destinations", f"{c['done']} of {n} done", dest_pct, "bad" if c["failed"] else ""))
        left, right = st.columns([1.3, 1])
        with left:
            st.html(P.h3("Each destination"))
            for d, s in r.dests.items():
                kind = "bad" if s["step"] == "failed" else ""
                st.html(P.progress_row(d, s["msg"] or s["step"], s["pct"], kind, s["step"]))
                if s["verify"] and s["verify"]["differ"]:
                    st.caption("Stages that differ: " + ", ".join(s["verify"]["differ"]))
        with right:
            st.html(P.h3("Activity"))
            st.html(f'<div class="sd-card">{P.log(r.log[:60])}</div>')
        if r.finished():
            if r.phase == "done":
                st.success("Run finished. Destinations that kept the pack appear as packs for the next run.")
            else:
                st.warning("Run finished with failures. Fix them, then start again.")
                if any(s["step"] == "failed" and s["job"] for s in r.dests.values()) and \
                        st.button("Watch the jobs again", type="primary", key="resume"):
                    pipeline.Run.resume(r)  # unbound call: also works for a run made before a code reload
                    st.rerun()

    live()
