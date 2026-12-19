"""Orchestrate history. Core owns every event; this module projects sessions into boards.

Each orchestrate session is one archive conversation (source='orchestrate'). Every change is one
message whose metadata carries a versioned event; projections in view.json are disposable caches
rebuilt from the archive whenever they are missing or marked dirty.
"""
import codecs, json, mimetypes, os, re, threading, time, uuid
from datetime import datetime, timezone
from pathlib import Path
from ai_convos import cli as core

V = 1
# DuckDB refuses a second attach of the same file inside one process, and the archive's file lock does not
# serialize threads, so the server's threads take turns here (always before a session lock).
ARCHIVE = threading.RLock()
STATUSES = ("planned", "working", "blocked", "done", "failed", "skipped")
# statuses a row can carry a reason for (--why); blocked rows set by an agent must
EXPLAINED = ("blocked", "failed", "skipped")
# what the agent waits on the user for: a question or permission to answer, or an action only the user can take (need)
LEAD, NEEDED = {"question": "Q:", "permission": "Q:", "action": "Action:", "secret": "Credentials:"}, ["Done", "Can't"]
CRED_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
def keychain(): return [k] if (k := os.environ.get("CONVOS_ORCHESTRATE_KEYCHAIN")) else []  # a keychain file instead of the login one
# Session status precedence: anything that needs the user wins, then live work, then trouble.
PRECEDENCE = ("input", "working", "blocked", "failed", "planned")
STATUS_LABEL = {"input": "waiting for the user", "done": "done", "failed": "failed", "closed": "closed"}
ALLOC = {"item": ("item", "i", "items"), "comment": ("comment", "c", "comments"), "ask": ("ask", "q", "asks"), "attach": ("attachment", "a", "attachments")}
AGENT_KINDS = {"item", "update", "activity", "attach", "ask", "cancel", "comment", "deliver", "meta", "runtime"}
# Antigravity and Muse come first because either started from a Claude Code shell inherits that one's id
PROVIDER_ENV = (("antigravity", "ANTIGRAVITY_CONVERSATION_ID"), ("muse", "MUSE_SESSION_ID"), ("claude-code", "CLAUDE_CODE_SESSION_ID"), ("codex", "CODEX_THREAD_ID"), ("codex", "CODEX_SESSION_ID"))

def now(): return datetime.now(timezone.utc).isoformat(timespec="milliseconds")
def root(): return core.PROJECT_ROOT/"orchestrate"
def sdir(sid): return root()/"sessions"/sid
def body_path(h): return core.DATA_DIR/"attachments"/h
def empty(): return dict(v=V, seq=0, session=None, prompt="", activity=None, runtime=None, closed=None, items={}, comments={}, asks={}, attachments={}, updated=None)
def new_id(): return "o"+uuid.uuid4().hex[:11]

def top(s, i):
    while s["items"][i]["parent"]: i = s["items"][i]["parent"]
    return i


def apply(s, e, body):
    kind, at, actor = e["kind"], e["at"], e["actor"]
    s["seq"], s["updated"] = e["seq"], at
    # only the user archives a finished row; anything new on it brings it back to the user's current work
    touched = e["item"] if kind == "update" else e["parent"] if kind == "item" else e["target"] if kind in ("comment", "attach", "ask") else None
    if touched: s["items"][top(s, touched)]["archived"] = None
    if kind == "open": s.update(session={**e["session"], "created": at}, prompt=body)
    elif kind == "meta": s["session"].update(e["changes"])
    elif kind == "activity": s["activity"] = dict(text=body, actor=actor, at=at) if body else None
    elif kind == "item": s["items"][e["item"]] = dict(id=e["item"], parent=e["parent"], title=e["title"], status=e["status"], eta=e.get("eta"), why=e.get("why"), description=body, actor=actor, created=at, updated=at, history=[dict(status=e["status"], actor=actor, at=at, why=e.get("why"))])
    elif kind == "update":
        item = s["items"][e["item"]]
        # a reason belongs to the status it explains, so a new status without one drops the old reason
        item.update({**({"why": None} if "status" in e["changes"] else {}), **e["changes"], **({"description": body} if e["description"] else {}), "updated": at})
        if item["status"] not in OPEN: item.pop("wake", None)
        # a new follow-up (or none) settles one the close suspended or the reopen found missed; so does the row leaving open work
        if item["status"] not in OPEN or "wake" in e["changes"]: (item.pop("suspended", None), item.pop("missed", None))
        if "status" in e["changes"]: item["history"].append(dict(status=e["changes"]["status"], actor=actor, at=at, why=e["changes"].get("why")))
    elif kind == "comment":
        if "wake" in e: s["items"][e["target"]].pop("wake", None)
        s["comments"][e["comment"]] = dict(id=e["comment"], target=e["target"], reply_to=e["reply_to"], actor=actor, text=body, files=e.get("files", []), at=at, delivered=None if actor in ("user", "orchestrate") or e.get("by") else at, notice=e.get("notice"), by=e.get("by"))
    elif kind == "attach":
        s["attachments"][e["attachment"]] = dict(id=e["attachment"], target=e["target"], actor=actor, caption=body, at=at, replaces=e.get("replaces"), replaced_by=None, **e["file"])
        # a newer version of a result takes its place on the row; the old one stays reachable by its id
        if e.get("replaces"): s["attachments"][e["replaces"]]["replaced_by"] = e["attachment"]
    elif kind == "ask": s["asks"][e["ask"]] = dict(id=e["ask"], target=e["target"], options=e["options"], multi=e["multi"], kind=e["ask_kind"], detail=e["detail"], text=body, actor=actor, at=at, answer=None, delivered=None, cancelled=None, expires=e.get("expires"))
    elif kind == "answer": s["asks"][e["ask"]]["answer"] = dict(choices=e["choices"], text=body, actor=actor, at=at)
    elif kind == "cancel": s["asks"][e["ask"]].update(cancelled=at, cancelled_by=actor, expired=e.get("expired"))
    elif kind == "deliver":
        for i in e["ids"]: (s["comments"] if i[0] == "c" else s["asks"])[i]["delivered"] = at
    elif kind == "runtime": s["runtime"] = {**e["runtime"], "at": at}
    elif kind == "archive":
        for i in e["items"]: s["items"][i].update(archived=at if e["archived"] else None, archived_by=actor if e["archived"] else None)
    elif kind == "close":
        s["closed"] = at
        # a closed session runs no follow-ups: each waits, suspended, for the reopen
        for x in s["items"].values():
            if x.get("wake"): x["suspended"] = x.pop("wake")
    elif kind == "reopen":
        # one that fell due meanwhile did not run and never fires late: it is missed; later ones stay suspended until restored
        for x in s["items"].values():
            if (w := x.get("suspended")) and "at" in w and w["at"] <= at: (x.pop("suspended"), x.update(missed=dict(w, closed=s["closed"])))
        s["closed"] = None
    if kind == "archive" and e["archived"]:
        for i, x in s["items"].items():
            if top(s, i) in e["items"]: (x.pop("wake", None), x.pop("suspended", None))
    return s

def within(s, target, scope):
    """True when target (an item id, or None for the session itself) lies inside the scope subtree."""
    if scope is None: return True
    while target is not None:
        if target == scope: return True
        target = s["items"][target]["parent"]
    return False

def check(s, e):
    kind, scope = e["kind"], e["scope"]
    def item(i, name="Item"):
        if i is not None and i not in s["items"]: raise ValueError(f"{name} {i} does not exist in this session")
        if not within(s, i, scope): raise ValueError(f"{name} {i or 'session'} is outside scope {scope}")
        return i
    if kind == "open": return
    if s["session"] is None: raise ValueError("Session history is missing its open event")
    if s["closed"] and kind not in ("reopen", "comment", "deliver", "runtime", "meta", "answer", "cancel", "archive"): raise ValueError("Session is closed; reopen it first")
    if kind == "item": item(e["parent"] if e["parent"] is not None or scope is None else scope, "Parent")
    if kind in ("update", "attach", "comment", "ask"): item(e.get("item", e.get("target")))
    if kind in ("item", "update") and e.get("status", e.get("changes", {}).get("status", "planned")) not in STATUSES: raise ValueError(f"Status must be one of {', '.join(STATUSES)}")
    if kind in ("item", "update"):
        changes = e if kind == "item" else e["changes"]
        after = changes["status"] if "status" in changes else s["items"][e["item"]]["status"]
        if changes.get("wake") and after not in OPEN: raise ValueError("Only open items can request a wake")
        if changes.get("why") and after not in EXPLAINED: raise ValueError(f"--why explains a {', '.join(EXPLAINED[:-1])} or {EXPLAINED[-1]} row, not a {after} one")
        # the user knows why they blocked a row; an agent's blocked row must tell the user what it waits for
        if changes.get("status") == "blocked" and not changes.get("why") and e["actor"] != "user": raise ValueError("Say why it is blocked: --why 'what it waits for'. If it waits on the user to do something, use need instead: convos orchestrate need 'WHAT THEY DO' --on ITEM")
    if kind == "comment" and e["reply_to"] is not None and e["reply_to"] not in s["comments"]: raise ValueError(f"Comment {e['reply_to']} does not exist")
    if kind == "comment" and not all(body_path(f["hash"]).is_file() for f in e.get("files", [])): raise ValueError("A comment image is missing from the archive")
    if kind in ("answer", "cancel"):
        if e["ask"] not in s["asks"]: raise ValueError(f"Question {e['ask']} does not exist")
        if (a := s["asks"][e["ask"]])["answer"] or a["cancelled"]: raise ValueError(f"Question {e['ask']} is {'expired' if a.get('expired') else 'already resolved'}")
        if kind == "answer" and a.get("expires") and a["expires"] <= now(): raise ValueError(f"{a['id']} expired at {clock(a['expires'])}; it can no longer be done")
        if kind == "cancel": item(a["target"], "Question")
        if kind == "answer" and a["options"] and not a["multi"] and len(e["choices"]) > 1: raise ValueError("This question takes one choice")
        if kind == "answer" and not set(e["choices"]) <= set(a["options"]): raise ValueError(f"Choices must be among: {', '.join(a['options'])}")
    if kind == "archive":
        if e["actor"] != "user" and not e["archived"]: raise ValueError("Only the user brings archived rows back")
        marks = None if e["actor"] == "user" else seen(s["session"]["id"])
        for i in e["items"]:
            if item(i) is None or s["items"][i]["parent"] is not None: raise ValueError(f"Only top-level rows are archived; {i} is not one")
            if marks is not None and (why := blocked(s, i, marks)): raise ValueError(why)
    if kind == "attach" and (old := e.get("replaces")):
        if old not in s["attachments"]: raise ValueError(f"Result {old} does not exist")
        if (a := s["attachments"][old])["target"] != e["target"]: raise ValueError(f"{old} is on {a['target'] or 'the session'}; a result replaces one on the same row")
        if a.get("replaced_by"): raise ValueError(f"{old} was already replaced by {a['replaced_by']}; replace that one")
    if kind == "deliver" and not all(i in (s["comments"] if i[0] == "c" else s["asks"]) for i in e["ids"]): raise ValueError("Unknown delivery id")

def _conv(s, sid, at):
    meta = s["session"]
    return dict(id=sid, source="orchestrate", title=meta["title"], created_at=meta["created"], updated_at=at, model=meta.get("model"), cwd=meta["cwd"], git_branch=None, project_id=None, metadata=json.dumps(dict(orchestrate={k: meta[k] for k in ("title", "provider", "origin", "cwd", "parent")})))

def emit(sid, kind, actor, body="", scope=None, blob=None, **fields):
    """Append one event through the core writer, then refresh the projection. Returns (state, event)."""
    core.secure_dir(sdir(sid))
    with ARCHIVE:
        if kind == "open":
            with core._core(ready=True, purpose="schema.orchestrate"): pass
        preview, e = _append(sid, kind, actor, body, scope, blob, fields)
    if kind in ("open", "meta"): bind(preview)
    return preview, e

def _append(sid, kind, actor, body, scope, blob, fields):
    with core.operation_lock(sdir(sid)/"lock", "orchestrate.session"):
        if kind == "open" and (sdir(sid)/"view.json").exists(): raise ValueError(f"Session {sid} already exists")
        s = empty() if kind == "open" else load(sid, strict=True)
        if kind in ALLOC: fields[ALLOC[kind][0]] = f"{ALLOC[kind][1]}{len(s[ALLOC[kind][2]])+1}"
        e = dict(v=V, seq=s["seq"]+1, kind=kind, actor=actor, at=now(), scope=scope, **fields)
        check(s, e)
        # Compare and consume under the session lock. A retry or stale timer cannot fire a replacement.
        if kind == "comment" and "wake" in e and (s["closed"] or s["items"][e["target"]].get("wake") != e["wake"]): return s, None
        mid = f"orchestrate-{sid}-{e['seq']}"
        msg = dict(id=mid, conversation_id=sid, role="user" if actor == "user" else "assistant", content=body, thinking=None, created_at=e["at"], model=None, metadata=json.dumps(dict(orchestrate=e)), parent_id=None)
        files = [e["file"]] if blob else e.get("files", [])
        attachs = [dict(id=f"{mid}-file{n or ''}", message_id=mid, filename=f["name"], mime_type=f["mime"], size=f["size"], path=str(body_path(f["hash"])), url=None, created_at=e["at"]) for n, f in enumerate(files)]
        preview = apply(json.loads(json.dumps(s)), e, body)
        convs = [_conv(preview, sid, e["at"])] if kind in ("open", "meta", "close", "reopen") else []
        core.atomic_write(sdir(sid)/"dirty", f"{os.getpid()} is writing; if it died, rebuild the projection from the archive\n")
        try: changed = core.commit_result(core.ParseResult(convs=convs, msgs=[msg], attachs=attachs, scopes=[], edit_scopes=[]), purpose="orchestrate.append")[-1]
        except BaseException as error:
            # refused before anything reached the archive, the cached projection is still exact; otherwise readers rebuild
            if isinstance(error, core.LockBusy): (sdir(sid)/"dirty").unlink(missing_ok=True)
            else: core.atomic_write(sdir(sid)/"dirty", "Rebuild the projection from the archive\n")
            raise
        if mid not in changed:
            core.atomic_write(sdir(sid)/"dirty", "Rebuild the projection from the archive\n")
            raise ValueError("Core did not accept this orchestrate event")
        save(sid, preview)
    return preview, e

def save(sid, s):
    core.atomic_json(sdir(sid)/"view.json", s)
    (sdir(sid)/"dirty").unlink(missing_ok=True)

def rebuild(sid):
    s, after = empty(), 0
    while True:
        with ARCHIVE, core._core(read_only=True, purpose="orchestrate.rebuild") as db:
            rows = db.execute("SELECT metadata, content FROM messages WHERE conversation_id=? AND TRY_CAST(json_extract_string(metadata,'$.orchestrate.seq') AS BIGINT)>? ORDER BY TRY_CAST(json_extract_string(metadata,'$.orchestrate.seq') AS BIGINT) LIMIT 500", [sid, after]).fetchall()
        if not rows: break
        for metadata, body in rows:
            e = json.loads(metadata)["orchestrate"]
            if e["v"] != V or e["seq"] != s["seq"]+1: raise ValueError(f"Orchestrate history for {sid} is incomplete or unsupported; keep the archive and inspect it")
            apply(s, e, body or "")
        after = s["seq"]
    if not after: raise ValueError(f"Orchestrate session {sid} is not in the archive")
    core.secure_dir(sdir(sid))
    save(sid, s)
    bind(s)
    return s

def writing(sid):
    """A live process is committing to this session: until its commit lands, the cached view is what the archive holds."""
    try: pid = int((sdir(sid)/"dirty").read_text().split()[0])
    except (OSError, ValueError, IndexError): return False
    try: return os.kill(pid, 0) is None
    except OSError: return False

def load(sid, strict=False):
    """The projection; rebuilt from the archive when missing or left dirty by a writer that died (always, for the writer itself)."""
    path = sdir(sid)/"view.json"
    if not path.exists() or ((sdir(sid)/"dirty").exists() and (strict or not writing(sid))): return rebuild(sid)
    try: s = json.loads(path.read_text())
    except ValueError: return rebuild(sid)
    return s if s.get("v") == V else rebuild(sid)

def peek(sid):
    """Cheap read for pollers: the cached projection, or None while it waits for a rebuild."""
    try: return None if (sdir(sid)/"dirty").exists() and not writing(sid) else json.loads((sdir(sid)/"view.json").read_text())
    except (OSError, ValueError): return None

def session_ids(): return sorted(p.parent.name for p in (root()/"sessions").glob("*/view.json")) if (root()/"sessions").exists() else []

def recover():
    """Rebuild projections for every archived session whose cache is missing (fresh machine, wiped cache)."""
    if not core.DB_PATH.exists(): return []
    with ARCHIVE, core._core(read_only=True, purpose="orchestrate.sessions") as db: archived = [r[0] for r in db.execute("SELECT id FROM conversations WHERE source='orchestrate'").fetchall()]
    return [rebuild(sid)["session"]["id"] for sid in archived if not (sdir(sid)/"view.json").exists() or (sdir(sid)/"dirty").exists()]

def bindings():
    try: return json.loads((root()/"bindings.json").read_text())
    except (OSError, ValueError): return {}

def bind(s):
    meta = s["session"]
    if not meta.get("provider_session"): return
    key = f"{meta['provider']}:{meta['provider_session']}"
    with core.operation_lock(root()/"bindings.lock", "orchestrate.bindings"):
        if (data := bindings()).get(key) != meta["id"]: core.atomic_json(root()/"bindings.json", {**data, key: meta["id"]})

def provider_identity():
    return next(((p, v) for p, name in PROVIDER_ENV if (v := os.environ.get(name))), (None, None))

def resolve(explicit=None):
    if explicit: return explicit
    if sid := os.environ.get("CONVOS_ORCHESTRATE_SESSION"): return sid
    provider, session = provider_identity()
    if session and (sid := bindings().get(f"{provider}:{session}")): return sid
    raise ValueError("This session has not joined orchestrate. Run: convos orchestrate join --title 'WHAT YOU ARE DOING'")

# what the user has read. When they last looked at each row is UI working state kept next to the session, never archive data;
# rows unchanged since tracking began count as read. A row is unread when something they did not do themselves happened since.
def seen(sid):
    path = sdir(sid)/"seen.json"
    try: return json.loads(path.read_text())
    except (OSError, ValueError): pass
    with core.operation_lock(sdir(sid)/"seen.lock", "orchestrate.seen"):
        if not path.exists(): core.atomic_json(path, dict(since=now(), items={}))
    return json.loads(path.read_text())

def mark_seen(sid, items):
    with core.operation_lock(sdir(sid)/"seen.lock", "orchestrate.seen"):
        marks, at = seen(sid), now()
        core.atomic_json(sdir(sid)/"seen.json", {**marks, "items": {**marks["items"], **{i: at for i in items}}})

def changed(s, i):
    """The last time anything happened on a row that the user did not do themselves."""
    return max([s["items"][i]["updated"], *(c["at"] for c in s["comments"].values() if c["target"] == i and c["actor"] != "user"),
                *(a["at"] for a in s["attachments"].values() if a["target"] == i), *(a["at"] for a in s["asks"].values() if a["target"] == i)])

def unread(s, marks): return {i for i in s["items"] if changed(s, i) > marks["items"].get(i, marks["since"])}

def blocked(s, root, marks):
    """Why an agent may not archive this top-level row yet, or None: its tree must be finished and read by the user."""
    tree, waiting = [i for i in s["items"] if top(s, i) == root], {a["target"] for a in open_asks(s)}
    if busy := [f"{i} {s['items'][i]['status']}" for i in tree if s["items"][i]["status"] not in ("done", "skipped")] + [f"{i} needs the user" for i in tree if i in waiting]:
        return f"{root} still has open work ({', '.join(busy)}); leave it on the board"
    if new := sorted(set(tree) & unread(s, marks), key=lambda i: int(i[1:])):
        return f"The user has not looked at {', '.join(new)} since it last changed; leave {root} on the board until they have"
    return None

# an owner action past its expiry is no longer open, even before the server records it expired
def open_asks(s): return [a for a in s["asks"].values() if a["answer"] is None and a["cancelled"] is None and not (a.get("expires") and a["expires"] <= now())]

def restorable(s, i):
    """The follow-up the close suspended on row i, while its time is still ahead."""
    if (m := s["items"][i].get("missed")): raise ValueError(f"{i}'s follow-up due {clock(m['at'])} was missed while the session was closed; give it a new time (--wake 30m) or clear it (--wake none)")
    if not (w := s["items"][i].get("suspended")): raise ValueError(f"{i} has no suspended follow-up")
    if "at" in w and w["at"] <= now(): raise ValueError(f"{i}'s suspended follow-up was due {clock(w['at'])}; give it a new time instead")
    return w

def suspense(s, since=None):
    """What a close holds back and a reopen finds: follow-ups suspended (restorable) or missed, the owner actions still open, and
    those that expired since a time (the close)."""
    return dict(suspended=[dict(item=i, at=x["suspended"].get("at")) for i, x in s["items"].items() if x.get("suspended")],
                missed=[dict(item=i, at=x["missed"]["at"]) for i, x in s["items"].items() if x.get("missed")],
                actions=[dict(ask=a["id"], item=a["target"], expires=a.get("expires")) for a in open_asks(s) if a["kind"] == "action"],
                expired=[dict(ask=a["id"], item=a["target"], at=a["expires"]) for a in s["asks"].values() if a.get("expired") and since and a["cancelled"] >= since])

def suspense_text(x, reopened=False):
    at = lambda t: f" {clock(t)}" if t else " on event"
    held = "they run only if restored: convos orchestrate set ITEM --wake restore" if reopened else "none runs while closed"
    return " ".join([*([f"Follow-ups suspended ({held}): {', '.join(f'{y['item']}{at(y['at'])}' for y in x['suspended'])}."] if x["suspended"] else []),
                     *([f"Missed while closed (they did not run): {', '.join(f'{y['item']} due{at(y['at'])}' for y in x['missed'])}."] if x["missed"] else []),
                     *([f"Owner actions still open: {', '.join(f'{y['ask']}' + (f' (expires {clock(y['expires'])})' if y['expires'] else '') for y in x['actions'])}."] if x["actions"] else []),
                     *([f"Expired while closed: {', '.join(f'{y['ask']} ({clock(y['at'])})' for y in x['expired'])}."] if x["expired"] else [])])

# an agent's estimate for an open row; rows created before ETAs existed carry none
OPEN = ("planned", "working", "blocked")
def overdue(s): return [i for i, x in s["items"].items() if x.get("eta") and x["status"] in OPEN and x["eta"] < now()]
def lapsed(s):
    """Rows whose ETA passed within the hour and whose agent has not been told: one notice per ETA, none for long-lapsed ones."""
    told = {c.get("notice") for c in s["comments"].values()}
    return [i for i in overdue(s) if not s["items"][i].get("archived") and secs(s["items"][i]["eta"]) < 3600 and f"eta:{i}:{s['items'][i]['eta']}" not in told]
def secs(at): return (datetime.now(timezone.utc)-datetime.fromisoformat(at)).total_seconds()
def span(x): return f"{round(x/60)}m" if x < 3600 else f"{round(x/3600)}h" if x < 86400 else f"{round(x/86400)}d"
def clock(at): return (t := datetime.fromisoformat(at).astimezone()).strftime("%H:%M" if t.date() == datetime.now().date() else "%a %H:%M")

def reminders(s, scope=None):
    """What the agent should tidy, appended to the output of its commands; empty while the board is in order."""
    mine, marks = [i for i in s["items"] if within(s, i, scope)], seen(s["session"]["id"])
    late = [s["items"][i] for i in overdue(s) if i in mine]
    # working rows with no news for half an hour, unless their ETA still covers them
    idle = [i for i in mine if s["items"][i]["status"] == "working" and not s["items"][i].get("eta") and secs(changed(s, i)) >= 1800]
    settled = [a for a in open_asks(s) if a["kind"] != "permission" and within(s, a["target"], scope) and any(c["actor"] == "user" and c["target"] == a["target"] and c["at"] > a["at"] for c in s["comments"].values())]
    waiting = pending(s, scope)
    # rows an agent blocked before reasons existed: the user cannot tell what they wait for
    unexplained = [i for i in mine if (x := s["items"][i])["status"] == "blocked" and not x.get("why") and not x.get("archived") and x["history"][-1]["actor"] != "user"]
    # finished an hour ago or more and read by the user since: the agent may take them off Current
    tidy = [i for i in mine if not s["items"][i]["parent"] and not s["items"][i].get("archived") and secs(changed(s, i)) >= 3600 and not blocked(s, i, marks)]
    # follow-ups a close suspended or the reopen found missed wait for the agent's decision once the session is open again
    held = [] if s["closed"] else [(i, x) for i in mine if (x := s["items"][i]).get("suspended") or x.get("missed")]
    return [*(f"{x['id']} is {span(secs(x['eta']))} past its ETA ({clock(x['eta'])}): finish it, or give it a new one: convos orchestrate set {x['id']} --eta 30m" for x in late),
            *(f"{i} is blocked without a reason the user can see. If it waits on the user to do something: convos orchestrate need 'WHAT THEY DO' --on {i}. Otherwise: convos orchestrate set {i} --why 'what it waits for'" for i in unexplained),
            *([f"Working with no news for 30+ min: {', '.join(f'{i} ({span(secs(changed(s, i)))})' for i in idle)}. Set the real status of any that finished, stalled, or stopped; give the rest an --eta"] if idle else []),
            *(f"{a['id']} on {a['target'] or 'the session'}: the user commented there after you asked. If that settled it: convos orchestrate withdraw {a['id']}" for a in settled),
            *([f"{len(waiting)} user message(s) have not reached you yet: convos orchestrate inbox"] if waiting else []),
            *([f"Finished and read by the user: {' '.join(tidy)}. Once the work has moved on: convos orchestrate archive {' '.join(tidy)}"] if tidy else []),
            *(f"{i}: its follow-up due {clock(x['missed']['at'])} fell while the session was closed and did not run. Recheck {i} now; then set a new one or clear this: convos orchestrate set {i} --wake none"
              if x.get("missed") else f"{i}: its follow-up{' at ' + clock(x['suspended']['at']) if 'at' in x['suspended'] else ' on event'} was suspended when the session closed. Restore it: convos orchestrate set {i} --wake restore, or drop it: --wake none" for i, x in held)]

def effective(s):
    waiting = {a["target"] for a in open_asks(s)}
    return {i: "input" if i in waiting else item["status"] for i, item in s["items"].items()}

def status(s):
    if s["closed"]: return "closed"
    values = set(effective(s).values()) | ({"input"} if open_asks(s) else set()) | ({"working"} if (s["runtime"] or {}).get("state") == "working" else set())
    return next((x for x in PRECEDENCE if x in values), "done" if s["items"] else "idle")

def pending(s, scope=None, again=()):
    """User words the agent has not received yet (and those in again, given once more): comments, answers, and questions the
    user dismissed, oldest first."""
    comments = [dict(type="comment", **c) for c in s["comments"].values() if (c["delivered"] is None or c["id"] in again) and within(s, c["target"], scope)]
    # cancelled_by exists only on questions cancelled since it was recorded; older ones were all cancelled by orchestrate
    answers = [dict(type="answer" if a["answer"] else "dismissed", **a) for a in s["asks"].values() if (a["answer"] or a.get("cancelled_by") == "user") and (a["delivered"] is None or a["id"] in again) and a["kind"] != "permission" and within(s, a["target"], scope)]
    return sorted(comments+answers, key=lambda x: x["answer"]["at"] if x["type"] == "answer" else x["cancelled"] if x["type"] == "dismissed" else x["at"])

def describe(s, entry):
    """One line of plain text an agent can act on, with the exact command to reply."""
    where = f"item {t} ({s['items'][t]['title']!r})" if (t := entry["target"]) else "the session"
    if entry["type"] == "answer":
        a = entry["answer"]
        note = f" | note: {a['text']!r}" if a["text"] else ""
        return f"- {entry['id']} answered on {where}: {LEAD[entry['kind']]} {entry['text']!r} -> {', '.join(a['choices']) or '(no choice)'}{note}"
    if entry["type"] == "dismissed": return f"- {entry['id']} dismissed by the user on {where} without an answer: {LEAD[entry['kind']]} {entry['text']!r}. Do not wait for it; ask again only if you still need it"
    if entry["actor"] == "orchestrate": return f"- {entry['id']} orchestrate notice on {where}: {entry['text']}"
    # another session's agent wrote here (a parent to its child, or back); the answer goes to that session, where its agent gets it
    if by := entry.get("by"):
        other, mine = (peek(by) or empty())["session"] or {}, s["session"]
        rel = "your parent session" if (mine.get("parent") or "").split(":")[0] == by else "your child session" if (other.get("parent") or "").split(":")[0] == mine["id"] else "session"
        return f"- {entry['id']} from {rel} {by} ({other.get('title')!r}) on {where}: {entry['text']!r}\n  answer in its session: convos orchestrate -s {by} say 'TEXT'"
    reply = f"convos orchestrate say{f' --on {t}' if t else ''} --reply {entry['id']} 'TEXT'"
    cid, sid = entry["id"], s["session"]["id"]
    images = "".join(f"\n  image: {local_file(sid, f, f'{cid}-{n+1}')}" for n, f in enumerate(entry.get("files", [])))
    # a comment often settles a question the user was asked here; the agent withdraws those so the board stops asking
    asked = [a["id"] for a in open_asks(s) if a["target"] == t and a["at"] < entry["at"]]
    still = f"\n  still open on {t or 'the session'}: {', '.join(asked)}. If this comment settles one, withdraw it: convos orchestrate withdraw {asked[0]}" if asked else ""
    return f"- {entry['id']} user comment on {where}{f' (reply to {r})' if (r := entry['reply_to']) else ''}: {entry['text']!r}{images}\n  reply in thread: {reply}{still}"

def local_file(sid, f, label):
    """A path with the file's extension that points at the archived body, so agents' image readers recognise it."""
    path = sdir(sid)/"files"/f"{label}{Path(f['name']).suffix or mimetypes.guess_extension(f['mime']) or ''}"
    if not path.is_symlink():
        core.secure_dir(path.parent)
        path.symlink_to(body_path(f["hash"]))
    return path

MAGIC = ((b"\x89PNG\r\n\x1a\n", "image", "image/png", ".png"), (b"\xff\xd8\xff", "image", "image/jpeg", ".jpg"), (b"GIF8", "image", "image/gif", ".gif"),
         (b"%PDF-", "pdf", "application/pdf", ".pdf"))
def typed(a):
    """A result attached under a name without an extension was stored as an untyped file; its bytes still say what it is.
    Only how the board shows it changes: the archived event keeps what the agent sent. HTML attached before it had a kind was text.
    Text under a type browsers only download (JSON, a patch, a script) is shown as text, so the user reads and copies it in place."""
    if a["kind"] == "text" and a["mime"] == "text/html": return {**a, "kind": "html"}
    if a["kind"] != "file": return a
    with body_path(a["hash"]).open("rb") as f: head = f.read(4096)
    bare = a["mime"] == "application/octet-stream"
    found = next(((k, m, x) for magic, k, m, x in MAGIC if head.startswith(magic)), None) if bare else None
    if bare and not found and head[:4] == b"RIFF" and head[8:12] == b"WEBP": found = ("image", "image/webp", ".webp")
    if bare and not found and head[4:8] == b"ftyp": found = ("video", "video/mp4", ".mp4")
    # agents' notes are markdown; anything else that reads as text without NUL bytes is shown as text
    if not found and b"\0" not in head:
        try: codecs.getincrementaldecoder("utf-8")().decode(head)
        except UnicodeDecodeError: pass
        else: found = ("text", a["mime"] if not bare else "text/plain", "") if Path(a["name"]).suffix or not bare else ("html", "text/html", ".html") if head.lstrip()[:15].lower().startswith((b"<!doctype html", b"<html")) else ("markdown", "text/markdown", ".md")
    return {**a, "kind": found[0], "mime": found[1], "name": a["name"]+found[2]} if found else a

def wait_for(sid, predicate, seconds):
    deadline = time.monotonic()+seconds
    while True:
        if (s := peek(sid)) is not None and (value := predicate(s)): return s, value
        if time.monotonic() >= deadline: return load(sid), None
        time.sleep(0.4)

def store_file(path): return store_bytes(Path(path).read_bytes())

def store_bytes(data):
    if (blob := core.attachment_body(data)) is None: raise ValueError(f"Attachment is larger than {core.ATTACHMENT_LIMIT} bytes")
    return blob, len(data)
