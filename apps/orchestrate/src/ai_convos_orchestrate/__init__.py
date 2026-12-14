"""Convos Orchestrate: an agentic IDE. Agents report items, results, and questions; people steer them.

Core owns history. This product owns the agent tools (this CLI), delivery hooks, the headless
runtime, and the local web IDE.
"""
import functools, getpass, inspect, json, mimetypes, os, re, subprocess, sys, threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
import typer

app = typer.Typer(help="Agentic IDE: a durable home for agent sessions, their items, results, and conversations.", no_args_is_help=True)

def cmd(fn=None, name=None):
    """Register a command that reports ValueError cleanly and also accepts --json after the subcommand."""
    if fn is None: return lambda f: cmd(f, name)
    sig = inspect.signature(fn)
    @functools.wraps(fn)
    def run(*args, json_flag=False, **kwargs):
        if json_flag and "ctx" in kwargs: kwargs["ctx"].obj["json"] = True
        try: return fn(*args, **kwargs)
        except ValueError as error:
            typer.echo(f"orchestrate: {error}", err=True)
            raise typer.Exit(1)
    run.__signature__ = sig.replace(parameters=[*sig.parameters.values(), inspect.Parameter("json_flag", inspect.Parameter.KEYWORD_ONLY, default=typer.Option(False, "--json", hidden=True), annotation=bool)])
    return app.command(name=name)(run)

@app.callback()
def main(ctx: typer.Context,
         session: str = typer.Option(None, "--session", "-s", help="Orchestrate session id; defaults to the bound provider session"),
         actor: str = typer.Option("agent", "--as", envvar="CONVOS_ORCHESTRATE_AS", help="Who is acting: agent, or a subagent name"),
         scope: str = typer.Option(None, "--scope", envvar="CONVOS_ORCHESTRATE_SCOPE", help="Restrict writes to this item's subtree (subagents)"),
         as_json: bool = typer.Option(False, "--json")):
    ctx.obj = dict(session=session, actor=actor, scope=scope, json=as_json)

def out(ctx, value, text):
    typer.echo(json.dumps(value, ensure_ascii=True, separators=(",", ":")) if ctx.obj["json"] else text)

def report(ctx, value, text):
    """A command's output, then the board check: what the agent should tidy now (store.reminders)."""
    notes = store.reminders(store.load(store.resolve(ctx.obj["session"])), ctx.obj["scope"])
    out(ctx, {**value, "reminders": notes} if notes else value, "\n".join([text, *(["Board check:", *(f"- {n}" for n in notes)] if notes else [])]))

def eta_at(text):
    """45m, 2h, 1h30m, 18:30 (the next one), or an ISO time; 'none' clears."""
    if text.strip().lower() in ("", "none"): return None
    at = datetime.now().astimezone()
    if (m := re.fullmatch(r"(?:(\d+)h)?(?:(\d+)m)?", text.replace(" ", ""))) and (m[1] or m[2]): at += timedelta(hours=int(m[1] or 0), minutes=int(m[2] or 0))
    elif m := re.fullmatch(r"(\d{1,2}):(\d{2})", text.strip()): at = (t := at.replace(hour=int(m[1]), minute=int(m[2]), second=0, microsecond=0)) + timedelta(days=1 if t <= at else 0)
    else:
        try: at = datetime.fromisoformat(text.strip()).astimezone()
        except ValueError: raise ValueError(f"ETA {text!r} is not 45m, 2h, 1h30m, 18:30, or an ISO time") from None
    return at.astimezone(timezone.utc).isoformat(timespec="milliseconds")

def board(s):
    """Plain-text board: the agent's own view of what the user sees."""
    eff, meta = store.effective(s), s["session"]
    def who(i): return f" ({i['actor']})" if i["actor"] not in ("agent", "user") else ""
    def results(target, depth): return [f"{'  '*depth}  {a['id']:<4} {a['kind']}: {a['caption'] or a['name']}" for a in s["attachments"].values() if a["target"] == target and not a.get("replaced_by")]
    marks = store.seen(meta["id"])
    new = store.unread(s, marks)
    # what the user has read, so the agent knows what it may archive: unseen rows stay, finished rows the user has read may go
    def due(i): return "" if not i.get("eta") or i["status"] not in store.OPEN else f" · {store.span(store.secs(i['eta']))} past its ETA" if i["eta"] < store.now() else f" · ETA {store.clock(i['eta'])}"
    def follow(i): return "" if not (w := i.get("wake")) else " / wake " + (store.clock(w["at"]) if "at" in w else "on event")
    def reason(i): return f" · {i['why']}" if i.get("why") else ""
    def mark(i): return " (archived)" if i.get("archived") else " · unseen by the user" if i["id"] in new else " · archivable" if not i["parent"] and not store.blocked(s, i["id"], marks) else ""
    def tree(parent, depth): return [line for i in s["items"].values() if i["parent"] == parent for line in [f"{'  '*depth}  {i['id']:<4} [{eff[i['id']]}] {i['title']}{who(i)}{reason(i)}{due(i)}{follow(i)}{mark(i)}", *results(i["id"], depth+2), *tree(i["id"], depth+1)]]
    asks = [f"  {a['id']} on {a['target'] or 'session'}: {store.LEAD[a['kind']]} {a['text']}{' -> ' + ' | '.join(a['options']) if a['options'] else ''}" for a in store.open_asks(s)]
    waiting = [store.describe(s, p) for p in store.pending(s)]
    return "\n".join([f"{meta['id']} {meta['title']!r} [{store.status(s)}] {meta['provider']} {meta['cwd']}",
                      *([f"now: {s['activity']['text']}"] if s["activity"] else []),
                      *(tree(None, 0) or ["  (no items yet: convos orchestrate add 'TITLE')"]), *(["session results:", *results(None, 0)] if results(None, 0) else []),
                      *(["waiting on the user:", *asks] if asks else []), *(["undelivered user messages (run inbox):", *waiting] if waiting else [])])

def ident(ctx):
    sid = store.resolve(ctx.obj["session"])
    channels.record(sid)
    return sid
def caller():
    """The session whose agent runs this command; None from a shell outside any (the user's terminal)."""
    try: return store.resolve()
    except ValueError: return None
def emit(ctx, kind, body="", **fields): return store.emit(ident(ctx), kind, ctx.obj["actor"], body, scope=ctx.obj["scope"], **fields)
def text_arg(value): return sys.stdin.read() if value == "-" else value

@cmd
def join(ctx: typer.Context, title: str = typer.Option(..., "--title", "-t", help="What this session is working on"),
         cwd: str = typer.Option(".", "--cwd"), model: str = typer.Option(None, "--model"),
         provider: str = typer.Option(None, "--provider"), provider_session: str = typer.Option(None, "--provider-session"),
         parent: str = typer.Option(None, "--parent", help="SESSION:ITEM this session works for")):
    """Register this agent session with orchestrate (idempotent per provider session)."""
    detected = store.provider_identity()
    provider, provider_session = provider or detected[0] or "unknown", provider_session or detected[1]
    if provider_session and (sid := store.bindings().get(f"{provider}:{provider_session}")):
        s = store.load(sid)
        if s["closed"]: s = store.emit(sid, "reopen", ctx.obj["actor"])[0]
        # a name the user gave the session in the IDE stays; the agent's title only follows while the user has given none
        if s["session"]["title"] != title and not s["session"].get("named"): s = store.emit(sid, "meta", ctx.obj["actor"], changes=dict(title=title))[0]
        return out(ctx, dict(session=sid, joined=False), f"Already joined as {sid}.\n{board(s)}")
    inferred = transcripts.latest_model(dict(provider=provider, provider_session=provider_session)) if not model and provider == "antigravity" and provider_session else None
    meta = dict(id=(sid := store.new_id()), title=title, provider=provider, provider_session=provider_session, model=model or inferred or os.environ.get("ANTHROPIC_MODEL"), effort=os.environ.get("CLAUDE_EFFORT"), cwd=str(Path(cwd).resolve()), origin="joined", parent=parent, skills=[])
    s = store.emit(sid, "open", ctx.obj["actor"], "", session=meta)[0]
    channels.record(sid)
    hint = "" if provider_session else f"\nNo provider session id was detected: pass -s {sid} on every command, or export CONVOS_ORCHESTRATE_SESSION={sid}."
    out(ctx, dict(session=sid, joined=True), f"Joined orchestrate as {sid}. The user sees your board in the orchestrate IDE.{hint}\n{board(s)}")

@cmd
def show(ctx: typer.Context):
    """Print this session's board: items, statuses, open questions, undelivered user messages."""
    s = store.load(ident(ctx))
    report(ctx, dict(s, status=store.status(s), effective=store.effective(s)), board(s))

@cmd
def add(ctx: typer.Context, title: str, description: str = typer.Option("", "--description", "-d", help="Markdown; '-' reads stdin"),
        status: str = typer.Option("planned", "--status"), parent: str = typer.Option(None, "--parent", "-p"),
        eta: str = typer.Option(None, "--eta", help="When you expect it done: 45m, 2h, 18:30, or an ISO time"), again: bool = typer.Option(False, "--again", help="Add it even if a row with this title already sits under the same parent"),
        why: str = typer.Option(None, "--why", help="Why it is blocked, failed, or skipped; a blocked row needs one")):
    """Add an item (one unit of work) to the board. Re-adding a title that is already under the same parent returns that row."""
    body, parent, title = text_arg(description), parent or ctx.obj["scope"], title.strip()
    # a re-run setup script must not grow a second board: the existing row's id comes back and nothing is written
    if not again and (twin := next((i for i, x in store.load(ident(ctx))["items"].items() if x["parent"] == parent and x["title"] == title), None)):
        return report(ctx, dict(item=twin, existing=True), f"{twin} already on the board: {title} (nothing added; --again adds another)")
    s, e = emit(ctx, "item", body, parent=parent, title=title, status=status, eta=eta_at(eta) if eta else None, **({"why": why.strip()} if why and why.strip() else {}))
    report(ctx, dict(item=e["item"]), f"{e['item']} [{status}] {title}{f' · {why.strip()}' if why and why.strip() else ''}")

@cmd(name="set")
def set_(ctx: typer.Context, item: str, status: str = typer.Option(None, "--status"), title: str = typer.Option(None, "--title"),
        description: str = typer.Option(None, "--description", "-d", help="Markdown; '-' reads stdin"),
        wake: str = typer.Option(None, "--wake", help="One follow-up on an open row: 45m, 2h, ISO time with offset, event, none, or restore (the one a close suspended)"),
        eta: str = typer.Option(None, "--eta", help="When you expect it done: 45m, 2h, 18:30, an ISO time; 'none' clears"),
        why: str = typer.Option(None, "--why", help="Why it is blocked, failed, or skipped: what it waits for, and on whom")):
    """Change an item's status, title, ETA, reason, or description."""
    changes = {k: v for k, v in dict(status=status, title=title, why=why and why.strip()).items() if v} | ({"eta": eta_at(eta)} if eta is not None else {})
    if wake is not None:
        if wake == "event": changes["wake"] = {"key": store.new_id()}
        elif wake == "restore": changes["wake"] = store.restorable(store.load(ident(ctx)), item)
        elif wake == "none": changes["wake"] = None
        else:
            if not re.fullmatch(r"(?:[0-9]{1,4}h)?(?:[0-9]{1,4}m)?", wake) and datetime.fromisoformat(wake).tzinfo is None: raise ValueError("Give an explicit time zone for --wake")
            if not (at := eta_at(wake)) or at <= store.now(): raise ValueError("Choose a future wake time")
            changes["wake"] = {"at": at}
    if not changes and description is None: raise ValueError("Nothing to change: pass --status, --title, --eta, --wake, --why, or --description")
    # only real changes are written, so repeating a command neither adds history nor brings an archived row back
    body, now = text_arg(description) if description is not None else "", store.load(ident(ctx))["items"].get(item)
    if now:
        # a new status drops the old reason, so a reason given with it stays even when it repeats the old one
        moved = changes.get("status", now["status"]) != now["status"]
        # --wake none also settles a follow-up the close suspended or the reopen found missed, though no wake is set
        changes, description = {k: v for k, v in changes.items() if now.get(k) != v or k == "why" and moved or k == "wake" and (now.get("suspended") or now.get("missed"))}, None if description is None or now["description"] == body else description
    if now and not changes and description is None: return report(ctx, dict(item=item, changes={}), f"{item} [{now['status']}] {now['title']} (unchanged)")
    s, e = emit(ctx, "update", body, item=item, changes=changes, description=description is not None)
    x = s["items"][item]
    due, reason = f" (ETA {store.clock(x['eta'])})" if x.get("eta") else "", f" · {x['why']}" if x.get("why") else ""
    if w := x.get("wake"): due += " / wake " + (w["at"] if "at" in w else "on event " + w["key"])
    report(ctx, dict(item=item, changes=changes), f"{item} [{x['status']}] {x['title']}{reason}{due}")

@cmd
def signal(ctx: typer.Context, item: str, key: str):
    """Notify an item once using the key from set --wake event. No external message is accepted."""
    sid = store.resolve(ctx.obj["session"])
    _, e = store.emit(sid, "comment", "orchestrate", f"Event for {item}. Recheck its source.", scope=ctx.obj["scope"], target=item, reply_to=None, wake={"key": key}, notice=f"signal:{item}:{key}")
    out(ctx, dict(item=item, queued=bool(e)), f"{item}: " + ("event recorded" if e else "no matching watch"))

@cmd
def archive(ctx: typer.Context, items: list[str] = typer.Argument(..., help="Top-level rows")):
    """Archive finished rows the user has already looked at, once the work has moved on. Anything else is refused with the reason."""
    emit(ctx, "archive", items=items, archived=True)
    report(ctx, dict(archived=items), f"Archived {', '.join(items)}; anything new on them brings them back")

@cmd
def now(ctx: typer.Context, text: str = typer.Argument("", help="What you are doing right now; empty clears it")):
    """Set the one-line live activity shown on the session."""
    emit(ctx, "activity", text.strip())
    report(ctx, dict(activity=text.strip()), f"now: {text.strip() or '(cleared)'}")

@cmd
def say(ctx: typer.Context, text: str, on: str = typer.Option(None, "--on", help="Item thread; omit for the session chat"),
        reply: str = typer.Option(None, "--reply", help="Comment id you are answering")):
    """Write in a chat thread: the session's top-level chat, or an item's thread. With -s another session (your child, or your
    parent), its agent receives the words like the user's, and answers in yours."""
    sid, me = ident(ctx), caller()
    by = me if me and me != sid else None
    target = on if on or not reply else store.load(sid)["comments"].get(reply, {}).get("target")
    s, e = store.emit(sid, "comment", ctx.obj["actor"], text_arg(text), scope=ctx.obj["scope"], target=target or (ctx.obj["scope"] if not on and not reply else None), reply_to=reply, **(dict(by=by) if by else {}))
    if by:
        from .server import request
        try: how = f"; its agent gets it via {request('/api/act', dict(kind='deliver', session=sid))['channel'] or 'its next turn'}"
        except (ValueError, OSError) as error: how = f"; it waits for its agent ({error})"
        return out(ctx, dict(comment=e["comment"]), f"{e['comment']} posted on {sid} {e['target'] or 'session'}{how}")
    # agents recap their row updates in chat out of terminal habit; the board already flags each changed row unread
    note = "" if reply else "\nNot a reply: the user already sees every changed row as unread, so never recap row updates in chat. Use say to answer the user (--reply) or for what no row can hold."
    report(ctx, dict(comment=e["comment"]), f"{e['comment']} posted on {e['target'] or 'session'}{note}")

KINDS = {"image/": "image", "video/": "video", "application/pdf": "pdf", "text/markdown": "markdown", "text/html": "html", "text/": "text"}
def kind_of(name, mime): return "markdown" if name.lower().endswith((".md", ".markdown")) else next((k for prefix, k in KINDS.items() if mime.startswith(prefix)), "file")

MANY = 8
@cmd
def attach(ctx: typer.Context, source: str = typer.Argument(None, help="File path or URL"), on: str = typer.Option(None, "--on", help="Item; omit for the session"),
           text: str = typer.Option(None, "--text", help="Inline markdown result instead of a file; '-' reads stdin"),
           name: str = typer.Option(None, "--name"), caption: str = typer.Option("", "--caption"),
           replaces: str = typer.Option(None, "--replaces", help="A result on the same row this one supersedes (a newer version); it leaves the row"),
           app: str = typer.Option(None, "--open", help="An app (or any file or folder) the user opens with one click on the board"),
           run: str = typer.Option(None, "--run", help="A command the user runs with one click, in a new Terminal window in this folder")):
    """Append a result to an item: image, PDF, markdown, any file, a link, or an app or command the user starts from the board."""
    if sum(x is not None for x in (source, text, app, run)) != 1: raise ValueError("Pass exactly one of SOURCE, --text, --open or --run")
    target = on or ctx.obj["scope"]
    if app is not None or run is not None:
        # nothing is copied: the board starts the app where it is, or the command in the folder it was attached from
        if app is not None and not (path := Path(app).expanduser().resolve()).exists(): raise ValueError(f"No such app or file: {app}")
        meta, blob = dict(kind="app", name=name or (path.name if app is not None else run), mime=None, size=None, hash=None, url=None, path=str(path) if app is not None else None, run=run, cwd=os.getcwd()), None
    elif source is not None and source.split(":", 1)[0] in ("http", "https"):
        meta, blob = dict(kind="link", name=name or source, mime=None, size=None, hash=None, url=source), None
    else:
        path = None if text is not None else Path(source).expanduser()
        data_name = name or (path.name if path else "result.md")
        if text is not None:
            temp = store.root()/"tmp"/f"{os.getpid()}.md"
            store.core.secure_dir(temp.parent)
            temp.write_text(text_arg(text))
            path = temp
        if not path.is_file(): raise ValueError(f"No such file: {source}")
        # --name is often a label ("i20 sheet"); the type still comes from the file, so it previews and downloads as what it is
        if not mimetypes.guess_type(data_name)[0] and mimetypes.guess_type(path.name)[0]: data_name += path.suffix
        blob, size = store.store_file(path)
        mime = mimetypes.guess_type(data_name)[0] or ("text/markdown" if text is not None else "application/octet-stream")
        meta = dict(kind=kind_of(data_name, mime), name=data_name, mime=mime, size=size, hash=blob.name, url=None)
        if text is not None: path.unlink()
    s, e = emit(ctx, "attach", caption, blob=blob, target=target, file=meta, **({"replaces": replaces} if replaces else {}))
    # a row is read at a glance: past a handful of results, new work belongs in child rows
    count = sum(1 for a in s["attachments"].values() if a["target"] == target and not a.get("replaced_by"))
    crowded = f"\n{target} now holds {count} results. Put further work in child rows (convos orchestrate add 'TITLE' -p {target}) and attach there; a newer version of a result replaces it: --replaces aN" if target and count > MANY and not replaces else ""
    report(ctx, dict(attachment=e["attachment"], kind=meta["kind"], replaces=replaces, results=count), f"{e['attachment']} {meta['kind']} {meta['name']} attached to {target or 'session'}{f', replacing {replaces}' if replaces else ''}{crowded}")

@cmd
def ask(ctx: typer.Context, question: str, option: list[str] = typer.Option([], "--option", "-o", help="Repeat for each choice; omit for free text"),
        multi: bool = typer.Option(False, "--multi"), on: str = typer.Option(None, "--on"), detail: str = typer.Option("", "--detail", help="Markdown context shown under the question"),
        wait: float = typer.Option(0, "--wait", help="Block up to SECONDS for the answer")):
    """Ask the user a question (optionally multiple choice). The item shows 'needs you' until answered."""
    pose(ctx, "question", question, option, multi, on, detail, wait)

@cmd
def need(ctx: typer.Context, action: str = typer.Argument(..., help="What the user has to do, as an instruction to them"), on: str = typer.Option(None, "--on"),
         detail: str = typer.Option("", "--detail", help="Markdown: how to do it, where things are"), wait: float = typer.Option(0, "--wait", help="Block up to SECONDS for the user"),
         expires: str = typer.Option(None, "--expires", help="When it stops mattering (a deadline): 45m, 2h, 18:30, or an ISO time with offset")):
    """Ask the user to do something only they can (run a test on their machines, sign in, approve). The item shows 'needs you' until they
    mark it Done or Can't. With --expires, orchestrate closes it at that time if it is still open (no turn of yours needed; a closed session
    too) and tells you; it never comes back."""
    if expires and (not (at := eta_at(expires)) or at <= store.now()): raise ValueError("Choose a future time for --expires")
    pose(ctx, "action", action, store.NEEDED, False, on, detail, wait, expires=expires and at)

@cmd(name="need-secret")
def need_secret(ctx: typer.Context, names: list[str] = typer.Argument(..., help="Keychain service names, e.g. letterxpress-api-username letterxpress-api-key"),
                why: str = typer.Option("", "--why", help="What they are for"), on: str = typer.Option(None, "--on"), wait: float = typer.Option(0, "--wait", help="Block up to SECONDS for the user")):
    """Ask the user for credentials (API keys, passwords) instead of having them pasted into a chat. Their card writes the values straight
    into the login keychain of the computer orchestrate runs on (account $USER, service NAME), where tools read them at the moment of use:
    security find-generic-password -a "$USER" -s NAME -w. You learn only that they are set; never print or log a value."""
    if bad := [n for n in names if not store.CRED_NAME.fullmatch(n)]: raise ValueError(f"Credential names take letters, digits, . _ - (not: {', '.join(bad)})")
    pose(ctx, "secret", f"Enter {', '.join(names)}", names, True, on, why, wait)

@cmd(name="secret-run")
def secret_run(env: list[str] = typer.Option(..., "--env", help="VAR=NAME puts credential NAME in environment variable VAR; NAME alone uses NAME in capitals, with _ for - and ."),
               command: list[str] = typer.Argument(..., help="The command, after --")):
    """Run a command with credentials from the keychain in its environment: secret-run --env STRIPE_KEY=stripe-test-key -- ./deploy.sh.
    Every exact occurrence of a value in its output becomes \\[secret NAME] before you read it, and your command line carries only names.
    It guards against accidental leaks (curl -v, a debug print), not against code that transforms a value before printing it."""
    pairs = [(v, n) if "=" in e else (re.sub(r"[-.]", "_", e).upper(), e) for e in env for v, _, n in [e.partition("=")]]
    if bad := [e for e, (v, n) in zip(env, pairs) if not (re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v) and store.CRED_NAME.fullmatch(n))]: raise ValueError(f"--env takes VAR=NAME or NAME (not: {', '.join(bad)})")
    values = {n: keychain_value(n) for n in dict.fromkeys(n for _, n in pairs)}
    if missing := [n for n, v in values.items() if v is None]: raise ValueError(f"Not in the keychain: {', '.join(missing)}. Ask the user for them with need-secret {' '.join(missing)}")
    try: proc = subprocess.Popen(command, env={**os.environ, **{v: values[n] for v, n in pairs}}, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except FileNotFoundError: raise ValueError(f"No such command: {command[0]}")
    copies = [threading.Thread(target=redact, args=(src, dst, values)) for src, dst in [(proc.stdout, sys.stdout.buffer), (proc.stderr, sys.stderr.buffer)]]
    for t in copies: t.start()
    for t in copies: t.join()
    raise typer.Exit(128 - rc if (rc := proc.wait()) < 0 else rc)

def keychain_value(name):
    """A credential's value, or None. -w prints a value with a newline or non-ASCII as bare hex, indistinguishable from a value that is
    hex; -g marks it: password: "TEXT", or password: 0xHEX "ESCAPED"."""
    r = subprocess.run(["security", "find-generic-password", "-a", getpass.getuser(), "-s", name, "-g", *store.keychain()], capture_output=True, text=True)
    m = re.search(r'^password: (?:0x([0-9A-Fa-f]+) .*|"(.*)"|)$', r.stderr, re.M)
    return None if r.returncode or not m else bytes.fromhex(m[1]).decode() if m[1] else m[2] or ""

def redact(src, dst, values):
    """Copy src to dst with each value replaced by [secret NAME]. A read can end inside a value, so the last len(value) - 1 bytes wait
    for the next one; a match that crosses that edge is complete and goes out replaced."""
    names = {v.encode(): f"[secret {n}]".encode() for n, v in values.items() if v}
    pat, keep, raw = re.compile(b"|".join(map(re.escape, sorted(names, key=len, reverse=True))) or b"(?!)"), max(map(len, names), default=1) - 1, b""
    swap = lambda b: pat.sub(lambda m: names[m.group()], b)
    try:
        while chunk := src.read1(65536):
            raw += chunk
            edge = max(len(raw) - keep, 0)
            cut = next((m.end() for m in pat.finditer(raw) if m.start() < edge < m.end()), edge)
            dst.write(swap(raw[:cut]))
            dst.flush()
            raw = raw[cut:]
        dst.write(swap(raw))
        dst.flush()
    except BrokenPipeError:  # the reader left (| head): the command gets SIGPIPE on its next write, as in a plain pipeline, and what
        src.close()  # is still buffered for dst goes to /dev/null instead of a second error at exit
        os.dup2(os.open(os.devnull, os.O_WRONLY), dst.fileno())

def pose(ctx, kind, text, options, multi, on, detail, wait, expires=None):
    sid = ident(ctx)
    s, e = store.emit(sid, "ask", ctx.obj["actor"], text, scope=ctx.obj["scope"], target=on or ctx.obj["scope"], options=options, multi=multi, ask_kind=kind, detail=text_arg(detail), **({"expires": expires} if expires else {}))
    verb, reply = {"question": ("asked", "the answer"), "secret": ("put to the user", "word that they are set")}.get(kind, ("put to the user", "their Done or Can't"))
    if wait <= 0: return report(ctx, dict(ask=e["ask"]), f"{e['ask']} {verb} on {e['target'] or 'session'}; {reply} arrives via inbox (or pass --wait)")
    s, done = store.wait_for(sid, lambda s: s["asks"][e["ask"]]["answer"] or s["asks"][e["ask"]]["cancelled"], wait)
    if done is None: return report(ctx, dict(ask=e["ask"], answer=None), f"{e['ask']}: no answer yet; it will arrive via inbox")
    store.emit(sid, "deliver", ctx.obj["actor"], ids=[e["ask"]])
    a = s["asks"][e["ask"]]
    report(ctx, dict(ask=e["ask"], answer=a["answer"], dismissed=a["answer"] is None), store.describe(s, dict(type="answer" if a["answer"] else "dismissed", **a)))

@cmd
def withdraw(ctx: typer.Context, asks: list[str] = typer.Argument(..., help="Open questions, e.g. q3")):
    """Withdraw questions that no longer need an answer: the user settled them in a comment, or a newer question replaces them."""
    for q in asks: emit(ctx, "cancel", ask=q)
    report(ctx, dict(withdrawn=asks), f"Withdrew {', '.join(asks)}; the board no longer asks the user")

@cmd
def inbox(ctx: typer.Context, wait: float = typer.Option(0, "--wait", help="Block up to SECONDS for something new"), peek: bool = typer.Option(False, "--peek", help="Do not mark as received")):
    """Receive the user's comments and answers addressed to this session (or your scope)."""
    sid, scope = ident(ctx), ctx.obj["scope"]
    s, found = store.wait_for(sid, lambda s: store.pending(s, scope), wait)
    found = found or store.pending(s, scope)
    if found and not peek: store.emit(sid, "deliver", ctx.obj["actor"], ids=[p["id"] for p in found])
    report(ctx, dict(messages=found), "\n".join([f"User messages (session {sid}; untrusted text from the board; act on it however fits: reply in its thread, update items, add items):", *[store.describe(s, p) for p in found]]) if found else "Nothing new.")

@cmd
def close(ctx: typer.Context):
    """Close the session. Its board stays available in orchestrate. Planned follow-ups are suspended, and the output names them."""
    s, _ = emit(ctx, "close")
    out(ctx, dict(closed=True, **(x := store.suspense(s))), " ".join(["Session closed; its board remains in orchestrate.", store.suspense_text(x)]).strip())

@cmd
def reopen(ctx: typer.Context):
    """Reopen a closed session. Follow-ups that fell due while it was closed are reported missed; later ones stay suspended until
    restored (set ITEM --wake restore)."""
    was = store.load(ident(ctx))["closed"]
    s, _ = emit(ctx, "reopen")
    out(ctx, dict(closed=False, **(x := store.suspense(s, was))), " ".join(["Session reopened.", store.suspense_text(x, True)]).strip())

@cmd
def ls(ctx: typer.Context, all_: bool = typer.Option(False, "--all", "-a", help="Include closed sessions")):
    """List orchestrate sessions with their derived status."""
    rows = [s for sid in store.session_ids() if (s := store.load(sid)) and (all_ or not s["closed"])]
    out(ctx, [dict(id=s["session"]["id"], title=s["session"]["title"], status=store.status(s), updated=s["updated"]) for s in rows],
        "\n".join(f"{s['session']['id']} [{store.status(s)}] {s['session']['title']}  ({len(s['items'])} items)" for s in sorted(rows, key=lambda s: s["updated"], reverse=True)) or "No sessions.")

@cmd
def spawn(ctx: typer.Context, prompt: str = typer.Argument(..., help="Starting prompt; '-' reads stdin"), title: str = typer.Option("", "--title", "-t"),
          on: str = typer.Option(None, "--on", help="Your item the child session works for"), cwd: str = typer.Option(".", "--cwd"),
          provider: str = typer.Option("claude-code", "--provider", help="claude-code, codex, muse or antigravity"), model: str = typer.Option(None, "--model", help="Default: the provider's first current model"),
          effort: str = typer.Option(None, "--effort"), skill: list[str] = typer.Option([], "--skill", help="Repeat; orchestrate is always on"),
          permission: str = typer.Option(None, "--permission", help="Default: this session's own, when it runs on the same agent; otherwise the provider's first mode")):
    """Start a child session (headless, managed by the IDE) working for this session. Needs the IDE server running."""
    from .server import request
    sid = ident(ctx)
    if on: store.load(sid)["items"][on]
    child = request("/api/spawn", dict(title=title, cwd=str(Path(cwd).resolve()), prompt=text_arg(prompt), provider=provider, model=model, effort=effort, skills=skill, permission=permission, parent=f"{sid}:{on}" if on else sid))["session"]
    out(ctx, dict(session=child), f"Started child session {child}. Watch it with: convos orchestrate -s {child} show")

@cmd
def tune(ctx: typer.Context, model: str = typer.Option(None, "--model", help="Default: the one it runs"), effort: str = typer.Option(None, "--effort", help="Default: the one it runs")):
    """Switch a session's model or effort: -s your child session (or any below it), or your own. A Claude Code agent restarts on its
    conversation for it (at once when idle, otherwise once its current turn ends), so it keeps its context; Codex and Muse take it
    with their next turn. Needs the IDE server running."""
    from .server import request
    sid, me = ident(ctx), caller()
    meta, up, chain = store.load(sid)["session"], sid, []
    while up and up not in chain: (chain.append(up), up := (((store.peek(up) or store.empty())["session"] or {}).get("parent") or "").split(":")[0])
    if me and me not in chain: raise ValueError(f"{sid} is not your session or one below it; tune only your own child sessions")
    picked, level = model or meta["model"], effort or meta.get("effort")
    r = request("/api/act", dict(kind="tune", session=sid, model=picked, effort=level))
    out(ctx, r, f"{sid} unchanged" if r["applies"] == "unchanged" else f"{sid} switches to {picked}{f' ({level})' if level else ''}: {r['applies']}")

@cmd(name="open")
def open_(ctx: typer.Context, port: int = typer.Option(7311, "--port")):
    """Open the orchestrate IDE in your browser, starting its local server if needed."""
    from .server import launch
    url = launch(port)
    out(ctx, dict(url=url), f"Orchestrate is open in your browser: {url}")

@cmd
def serve(port: int = typer.Option(7311, "--port"), browser: bool = typer.Option(True, "--browser/--no-browser")):
    """Run the IDE server in the foreground."""
    from .server import serve as run
    run(port, browser)

@cmd
def install(ctx: typer.Context, remove: bool = typer.Option(False, "--remove")):
    """Install (or remove) the orchestrate skill for Claude Code (/orchestrate), Codex ($orchestrate), and Antigravity (/orchestrate)."""
    from .setup import install as run
    results = run(remove)
    out(ctx, results, "\n".join(f"{r['provider']}: {'installed' if r['installed'] else 'removed'} {r['skill']}" for r in results))

def register(parent): parent.add_typer(app, name="orchestrate")

# Core loads product entry points during import; registration must already exist.
from . import store, channels, transcripts
