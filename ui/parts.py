"""HTML builders in the Export Desk style. Every value from Snowflake or the user goes through esc()."""
from html import escape

FLOW = [("Pack", "once, in the source"), ("Share", "MIG_* to each account"), ("Mount", "MIG_SRC_* in each"),
        ("Unpack", "objects + stage files"), ("Keep pack", "own copy, can resend"), ("Verify", "files and GB")]

# icons are CSS masks of SVG data URIs (st.html drops inline <svg> in some places)
BRAND = ('<div class="sd-brand"><i class="sd-logo"></i><div><b>Share Desk</b>'
         '<span>Snowflake pack and share</span></div></div>')
ICONS = ("q", "swap", "ok", "bell")


def esc(v):
    return escape(str(v if v is not None else ""))


def bar(title, sub, pill):
    return f'<div class="sd-bar"><div><h1>{esc(title)}</h1><p>{esc(sub)}</p></div><span class="sd-pill">{esc(pill)}</span></div>'


def who(label, account, region):
    return f'<div class="sd-who"><small>Source</small><b>{esc(label)}</b><br>{esc(account)} · {esc(region)}</div>'


def kpis(items, icons=ICONS):
    """items: up to 4 (number, label). Counts only: text values belong in kv()."""
    return '<div class="sd-kpis">' + "".join(
        f'<div class="sd-kpi k{i + 1}"><div class="ico"><i class="ic-{icons[i % 4]}"></i></div>'
        f'<b>{esc(v)}</b><span>{esc(l)}</span></div>' for i, (v, l) in enumerate(items[:4])) + "</div>"


def kv(pairs, title=""):
    """Template details list in a card: (label, value)."""
    rows = "".join(f"<dt>{esc(k)}</dt><dd title=\"{esc(v)}\">{esc(v)}</dd>" for k, v in pairs)
    return f'<div class="sd-card">{f"<h3>{esc(title)}</h3>" if title else ""}<dl class="sd-kv">{rows}</dl></div>'


def h3(text):
    return f'<h3 class="sd-h3">{esc(text)}</h3>'


def flow(states):
    """states: one of '', 'done', 'cur', 'skip', 'bad' per FLOW step."""
    out = ['<div class="sd-flow"><svg viewBox="0 0 1180 150" role="img" aria-label="Pipeline steps">',
           '<defs><marker id="a" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto">'
           '<path d="M0 1L9 5L0 9z" fill="context-stroke"/></marker></defs>',
           '<rect class="band" x="0" y="4" width="1180" height="142" rx="16"/><text class="lane" x="20" y="28">PIPELINE</text>']
    for i, ((t, s), st) in enumerate(zip(FLOW, states)):
        x = 20 + i * 192
        if i:
            out.append(f'<path class="edge" marker-end="url(#a)" d="M{x - 22},90 H{x - 2}"/>')
        mark = "✓" if st == "done" else "!" if st == "bad" else str(i + 1)
        ring = '<rect class="ring" width="170" height="76" rx="12"/>' if st == "cur" else ""
        out.append(f'<g class="node {st}" transform="translate({x},52)"><rect width="170" height="76" rx="12"/>{ring}'
                   f'<circle cx="18" cy="-2" r="12"/><text class="n" x="18" y="2.5">{mark}</text>'
                   f'<text class="t" x="85" y="34" text-anchor="middle">{esc(t)}</text>'
                   f'<text class="s" x="85" y="54" text-anchor="middle">{esc(s)}</text></g>')
    return "".join(out) + "</svg></div>"


def tag(text, kind=""):
    return f'<em class="sd-tag {kind}">{esc(text)}</em>'


def item(title, sub, tags="", current=False):
    """tags: pre-built tag() HTML."""
    return f'<div class="sd-item{" cur" if current else ""}"><b>{esc(title)}</b><span>{esc(sub)}</span>{tags}</div>'


def empty(text):
    return f'<div class="sd-empty">{esc(text)}</div>'


def rule(text):
    return f'<div class="sd-rule">{esc(text)}</div>'


def head(title, meta, segs, caption):
    """segs: one of 'd' done, 'c' current, 'x' failed, '' open per step."""
    s = "".join(f'<i class="{c}"></i>' for c in segs)
    return (f'<div class="sd-head"><div><div class="id">{esc(title)}</div><div class="meta">{esc(meta)}</div></div>'
            f'<div class="sd-progw"><div class="sd-prog">{s}</div><small>{esc(caption)}</small></div></div>')


def pct_bar(pct):
    p = max(0, min(100, int(pct or 0)))
    return f'<div class="sd-bar2"><i style="width:{p}%"></i></div>'


def log(entries):
    """entries: (time, text), newest first."""
    if not entries:
        return empty("No activity yet.")
    return '<ul class="sd-log">' + "".join(f"<li>{esc(m)}<time>{esc(t)}</time></li>" for t, m in entries) + "</ul>"


def step_head(n, title, summary, state):
    """state: done | cur | todo."""
    mark = "✓" if state == "done" else str(n)
    return (f'<div class="sd-step {state}"><span class="num">{mark}</span><div><b>{esc(title)}</b>'
            f'{f"<span>{esc(summary)}</span>" if summary else ""}</div></div>')


def steps_side(names, current):
    out = ['<ol class="sd-steps">']
    for i, n in enumerate(names, 1):
        st = "done" if i < current else "cur" if i == current else ""
        out.append(f'<li class="{st}"><span>{"✓" if st == "done" else i}</span>{esc(n)}</li>')
    return "".join(out) + "</ol>"


def overall(done, total):
    p = round(100 * done / max(total, 1))
    return (f'<div class="sd-overall"><div class="sd-bar2"><i style="width:{p}%"></i></div>'
            f'<small>{done} of {total} steps done · {p}%</small></div>')


def progress_row(title, msg, pct, kind="", step=""):
    """One labelled progress bar: kind 'bad' paints it red."""
    p = max(0, min(100, int(pct or 0)))
    badge = f'<em class="sd-tag {"bad" if kind == "bad" else "ok" if step == "done" else ""}">{esc(step)}</em>' if step else ""
    return (f'<div class="sd-row"><div class="top"><b>{esc(title)}</b>{badge}<span class="pct">{p}%</span></div>'
            f'<div class="sd-bar2 {kind}"><i style="width:{p}%"></i></div><small>{esc(msg)}</small></div>')


def flow_states(r):
    """FLOW node states from a pipeline.Run."""
    if r.phase == "pack":
        pack = "cur"
    elif r.phase == "failed" and not r.stages:
        pack = "bad"
    else:
        pack = "done" if r.repacked else "skip"
    c, n = r.counts(), len(r.dests)
    rest = "done" if n and c["done"] == n else "bad" if r.finished() and c["failed"] else \
        "cur" if r.phase == "install" else ""
    return [pack] + [rest] * 5
