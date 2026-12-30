"""High-value tests for Antigravity protocol & runtime invariants in Convos Orchestrate."""
import json, queue
from typer.testing import CliRunner

from ai_convos_orchestrate import app as orch_app, runtime, store, transcripts


def _ag_transcript(app_dir, sid, events):
    p = app_dir / "brain" / sid / ".system_generated" / "logs" / "transcript_full.jsonl"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("\n".join(map(json.dumps, events)) + "\n")
    return p


def test_antigravity_models_cache_and_command_invariants(tmp_path, monkeypatch):
    raw = (
        "\r\x1b[32mgemini-4-neon-high\tGemini 4 Neon (High)\x1b[0m\n"
        "gemini-4-neon-xhigh            Gemini 4 Neon (XHigh)\n"
        "gemini-4-neon-low\tGemini 4 Neon (Low)\n"
        "gemini-pro-orchestrator\tOrchestrator (Carbon)\n"
    )
    fake_agy = tmp_path / "agy"
    fake_agy.write_text("#!/bin/sh\n")
    calls = []
    monkeypatch.setattr(runtime.shutil, "which", lambda name: str(fake_agy) if name == "agy" else None)
    monkeypatch.setattr(runtime.subprocess, "run", lambda *a, **k: (calls.append(a), type("R", (), {"stdout": raw})())[1])
    runtime.SCANNED.clear()
    parsed = runtime.antigravity_models()
    assert parsed == [
        {"id": "gemini-4-neon", "efforts": ["low", "high", "xhigh"], "effort": "high"},
        {"id": "gemini-pro-orchestrator", "efforts": [], "effort": None},
    ]
    runtime.SCANNED.clear()
    assert runtime.antigravity_models() == parsed and len(calls) == 1
    sid = "oabcdef01234"
    meta = dict(id=sid, title="T", provider="antigravity", provider_session=None, model="gemini-4-neon-xhigh", effort="high", permission="accept-edits", cwd=str(tmp_path), origin="gui", skills=["orchestrate"])
    cmd = runtime.command(sid, meta, resume=False)
    assert cmd[cmd.index("--model") + 1] == "gemini-4-neon" and cmd[cmd.index("--effort") + 1] == "high"
    assert "--conversation" not in cmd and "--sandbox" in cmd and runtime.MARK.search(f"99 /opt/homebrew/Caskroom/antigravity-cli/1.5.18/antigravity --log-file {cmd[cmd.index('--log-file') + 1]}")[1] == sid
    cmd_resume = runtime.command(sid, {**meta, "provider_session": "uuid-1", "permission": "always-proceed"}, resume=True)
    assert "--conversation" in cmd_resume and "--dangerously-skip-permissions" in cmd_resume and "--sandbox" not in cmd_resume
    monkeypatch.setenv("ANTIGRAVITY_CSRF_TOKEN", "secret")
    assert not any(k.startswith("ANTIGRAVITY_") for k in runtime.child_env(sid))


def test_antigravity_stream_json_send_read_and_permit(tmp_path, monkeypatch):
    sid = "oabcdef01235"
    meta = dict(id=sid, title="T", provider="antigravity", provider_session=None, model="gemini-4-neon", effort="high", permission="accept-edits", cwd=str(tmp_path), origin="gui", parent=None, skills=["orchestrate"])
    store.emit(sid, "open", "user", "hello", session=meta)
    q = queue.SimpleQueue()
    live_proc = type("P", (), {"poll": lambda self: None, "wait": lambda self: 0})()
    done_proc = type("P", (), {"poll": lambda self: 0, "wait": lambda self: 0})()
    p = dict(pid=99999, proc=live_proc, busy=False, stdin=object(), outbox=q, given={}, provider="antigravity")
    runtime.PROCS[sid] = p
    try:
        runtime.send(sid, "ping")
        assert json.loads(q.get_nowait().decode()) == {"event": "user", "message": {"content": "ping"}} and p["busy"] is True
        assert runtime.permit(sid, "always-proceed") == "after turn"
        assert p.get("relaunch") == "switched this session's permission" and q.empty()
    finally:
        runtime.PROCS.pop(sid, None)
    (store.sdir(sid) / "stdout.jsonl").write_text(
        json.dumps({"event": "init", "conversation_id": "33333333-4444-5555-6666-777777777777"}) + "\n"
        + json.dumps({"event": "result", "result": {"status": "SUCCESS", "num_turns": 2}}) + "\n"
    )
    states, real_set = [], runtime.set_runtime
    monkeypatch.setattr(runtime, "set_runtime", lambda s, st, **kw: (states.append((st, kw)), real_set(s, st, **kw))[1])
    p2 = dict(pid=99999, proc=done_proc, busy=True, stdin=object(), outbox=queue.SimpleQueue(), given={}, provider="antigravity")
    runtime.read(sid, p2, 0)
    reloaded = store.load(sid)
    assert reloaded["session"]["provider_session"] == "33333333-4444-5555-6666-777777777777" and p2["busy"] is False
    assert ("idle", {"started": True, "pid": 99999, "turns": 2}) in states and states[-1][0] == "stopped"


def test_antigravity_join_transcripts_and_plan_move(tmp_path, monkeypatch):
    ag_app, sid_uuid = tmp_path / "ag", "44444444-5555-6666-7777-888888888888"
    p = _ag_transcript(ag_app, sid_uuid, [
        {"step_index": 0, "type": "USER_INPUT", "status": "DONE", "created_at": "2026-11-27T10:00:00Z", "content": "hi"},
        {"step_index": 1, "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": "2026-11-27T10:00:01Z", "content": "ok", "model": "gemini-4-neon-xhigh"},
    ])
    db = ag_app / "conversations" / f"{sid_uuid}.db"; db.parent.mkdir(parents=True); db.write_text("")
    monkeypatch.setenv("ANTIGRAVITY_APP_DATA_DIR", str(ag_app))
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", sid_uuid)
    for k in ("CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID", "MUSE_SESSION_ID", "CONVOS_ORCHESTRATE_SESSION"): monkeypatch.delenv(k, raising=False)
    transcripts.FOUND.clear(); transcripts.STATE.clear(); transcripts.SEEN.clear()
    res = CliRunner().invoke(orch_app, ["join", "--title", "AG task", "--json"])
    assert res.exit_code == 0, res.output
    s = store.load(json.loads(res.output)["session"])
    osid = s["session"]["id"]
    assert (s["session"]["provider"], s["session"]["provider_session"], s["session"]["model"]) == ("antigravity", sid_uuid, "gemini-4-neon-xhigh")
    # Delivered message recognition + quota limit detection/clearing
    p.write_text(p.read_text() + json.dumps({"step_index": 2, "type": "USER_INPUT", "status": "DONE", "created_at": "2026-11-27T10:00:02Z", "content": f"[orchestrate] 1 new from the user (session {osid}):\n- c1 user comment: check"}) + "\n" + json.dumps({"step_index": 3, "type": "PLANNER_RESPONSE", "status": "ERROR", "created_at": "2026-11-27T10:01:00Z", "error": "RESOURCE_EXHAUSTED: quota exceeded"}) + "\n")
    assert transcripts.arrived(s["session"]) == {"c1"} and "quota exceeded" in transcripts.limit(s["session"])["text"]
    p.write_text(p.read_text() + json.dumps({"step_index": 4, "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": "2026-11-27T10:02:00Z", "content": "back", "model": "gemini-4-neon-xhigh"}) + "\n")
    assert transcripts.limit(s["session"]) is None
    # plan_move: interactive TUI detected; headless holder blocked
    monkeypatch.setattr(runtime.subprocess, "run", lambda *a, **k: type("R", (), {"stdout": "54321\n"})())
    monkeypatch.setattr(runtime, "commands", lambda pids: {54321: "/opt/homebrew/Caskroom/antigravity-cli/1.5.18/antigravity --mode plan"})
    monkeypatch.setattr(runtime, "antigravity_version", lambda: "1.5.18")
    plan = runtime.plan_move(s)
    assert plan["blocked"] is None and (plan["pid"], plan["model"], plan["effort"], plan["permission"]) == (54321, "gemini-4-neon", "xhigh", "plan")
    monkeypatch.setattr(runtime, "commands", lambda pids: {54321: "agy --input-format stream-json"})
    assert "headless" in runtime.plan_move(s)["blocked"]


def test_claude_auto_mode_offered_first_and_switched_in_place(tmp_path, monkeypatch):
    help_new = 'Options:\n  --permission-mode <mode>   Permission mode to use (choices: "acceptEdits",\n                             "auto", "bypassPermissions", "plan")\n  --permission-prompts <t>   Who answers\n'
    help_old = help_new.replace('"auto", ', "")
    fake = tmp_path / "claude"
    fake.write_text("#!/bin/sh\n")
    out, calls = [help_new], []
    monkeypatch.setattr(runtime.shutil, "which", lambda name: str(fake) if name == "claude" else None)
    monkeypatch.setattr(runtime.subprocess, "run", lambda *a, **k: (calls.append(a), type("R", (), {"returncode": 0, "stdout": out[0]})())[1])
    runtime.SCANNED.clear()
    assert runtime.claude_permissions() == ["auto", "default", "acceptEdits", "plan", "bypassPermissions"]
    assert runtime.claude_permissions()[0] == "auto" and len(calls) == 1  # cached per binary
    # Claude Code 2.1.333 names default manual and adds dontAsk; a mode orchestrate does not know yet comes last
    out[0] = '  --permission-mode <mode>   Mode (choices: "acceptEdits", "auto",\n                             "bypassPermissions", "manual", "dontAsk",\n                             "plan", "zen")\n  --permission-prompts <t>   "host" or "none"\n'
    runtime.SCANNED.clear()
    assert runtime.claude_permissions() == ["auto", "default", "acceptEdits", "plan", "dontAsk", "bypassPermissions", "zen"]
    # an older Claude Code without auto keeps the modes every Claude Code takes
    out[0] = help_old
    runtime.SCANNED.clear()
    assert runtime.claude_permissions() == runtime.PERMISSIONS["claude-code"]
    out[0] = help_new
    runtime.SCANNED.clear()
    # a live agent switches into auto at once, with no restart
    sid = "oabcdef01236"
    meta = dict(id=sid, title="T", provider="claude-code", provider_session="55555555-6666-7777-8888-999999999999", model="claude-opus-5-5", effort=None, permission="default", cwd=str(tmp_path), origin="gui", parent=None, skills=["orchestrate"])
    store.emit(sid, "open", "user", "hello", session=meta)
    q = queue.SimpleQueue()
    live_proc = type("P", (), {"poll": lambda self: None, "wait": lambda self: 0})()
    runtime.PROCS[sid] = dict(pid=99999, proc=live_proc, busy=True, stdin=object(), outbox=q, given={}, provider="claude-code", bypassable=False)
    try:
        assert runtime.permit(sid, "auto") == "now"
        sent = json.loads(q.get_nowait().decode())
        assert sent["request"] == {"subtype": "set_permission_mode", "mode": "auto"}
        assert store.load(sid)["session"]["permission"] == "auto" and runtime.switching(sid, store.load(sid)["session"]) is None
    finally:
        runtime.PROCS.pop(sid, None)
    cmd = runtime.command(sid, {**meta, "permission": "auto"}, resume=False)
    assert cmd[cmd.index("--permission-mode") + 1] == "auto"


def test_claude_permissions_detection_failures_are_cached_briefly(tmp_path, monkeypatch):
    fake = tmp_path / "claude"
    fake.write_text("#!/bin/sh\n")
    calls, outcome = [], ["timeout"]
    def run(*a, **k):
        calls.append(a)
        if outcome[0] == "timeout": raise runtime.subprocess.TimeoutExpired(a[0], 15)
        return type("R", (), {"returncode": 1, "stdout": ""})()
    monkeypatch.setattr(runtime.shutil, "which", lambda name: str(fake) if name == "claude" else None)
    monkeypatch.setattr(runtime.subprocess, "run", run)
    runtime.SCANNED.clear()
    assert runtime.claude_permissions() == runtime.PERMISSIONS["claude-code"] and runtime.claude_permissions() == runtime.PERMISSIONS["claude-code"]
    assert len(calls) == 1  # a hanging --help is not asked again on every call
    outcome[0] = "failed"
    runtime.SCANNED["claude_permissions"] = (*runtime.SCANNED["claude_permissions"][:2], 0)  # its 5 minutes are over
    assert runtime.claude_permissions() == runtime.PERMISSIONS["claude-code"] and len(calls) == 2
    assert runtime.SCANNED["claude_permissions"][2] != float("inf")  # a failed --help is asked again later, not trusted until an update


def _live_claude(tmp_path, monkeypatch, sid, permission, version):
    help_new = 'Options:\n  --permission-mode <mode>   Mode (choices: "acceptEdits", "auto",\n                             "bypassPermissions", "plan")\n  --print\n'
    fake = tmp_path / "claude"
    fake.write_text("#!/bin/sh\n")
    monkeypatch.setattr(runtime.shutil, "which", lambda name: str(fake) if name == "claude" else None)
    monkeypatch.setattr(runtime.subprocess, "run", lambda *a, **k: type("R", (), {"returncode": 0, "stdout": help_new})())
    monkeypatch.setattr(runtime, "claude_version", lambda: "2.1.333")
    runtime.SCANNED.clear()
    meta = dict(id=sid, title="T", provider="claude-code", provider_session="55555555-6666-7777-8888-99999999999a", model="claude-opus-5-5", effort=None, permission=permission, cwd=str(tmp_path), origin="gui", parent=None, skills=["orchestrate"])
    store.emit(sid, "open", "user", "hello", session=meta)
    live_proc = type("P", (), {"poll": lambda self: None, "wait": lambda self: 0})()
    p = runtime.PROCS[sid] = dict(pid=99999, proc=live_proc, busy=False, stdin=object(), outbox=queue.SimpleQueue(), given={}, provider="claude-code", bypassable=True, version=version)
    return p


def _reply(p):
    rid = json.loads(p["outbox"].get_nowait().decode())["request_id"]
    return lambda ok: dict(type="control_response", response=dict(subtype="success", request_id=rid) if ok else dict(subtype="error", request_id=rid, error="Cannot set permission mode", error_code="invalid_mode"))


def _read(sid, p, events):
    (store.sdir(sid) / "stdout.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
    p["proc"] = type("P", (), {"poll": lambda self: 0, "wait": lambda self: 0})()
    runtime.read(sid, p, 0)


def test_claude_refused_switch_reverts_or_restarts_and_turns_report_mode(tmp_path, monkeypatch):
    # an agent as new as the installed Claude Code that refuses auto: the session goes back to what it runs
    sid = "oabcdef01237"
    p = _live_claude(tmp_path, monkeypatch, sid, "default", "2.1.333")
    try:
        assert runtime.permit(sid, "auto") == "now"
        reply = _reply(p)
        assert store.load(sid)["session"]["permission"] == "auto" and p["asked"]
        # a turn that started before the switch still reports default; it must not undo the switch on its way
        _read(sid, p, [dict(type="system", subtype="init", permissionMode="default"), reply(False)])
        assert store.load(sid)["session"]["permission"] == "default" and not p["asked"] and not p.get("relaunch")
    finally: runtime.PROCS.pop(sid, None)
    # an agent older than the installed Claude Code restarts on its conversation into auto
    sid = "oabcdef01238"
    p = _live_claude(tmp_path, monkeypatch, sid, "default", "2.1.200")
    try:
        runtime.permit(sid, "auto")
        _read(sid, p, [_reply(p)(False)])
        assert store.load(sid)["session"]["permission"] == "auto" and p["relaunch"] == "switched this session's permission"
    finally: runtime.PROCS.pop(sid, None)
    # an accepted switch stays; a later turn that reports another mode (auto unavailable for this model) is recorded
    sid = "oabcdef01239"
    p = _live_claude(tmp_path, monkeypatch, sid, "default", "2.1.333")
    try:
        runtime.permit(sid, "auto")
        _read(sid, p, [_reply(p)(True), dict(type="system", subtype="init", permissionMode="auto")])
        assert store.load(sid)["session"]["permission"] == "auto"
        _read(sid, p, [dict(type="system", subtype="init", permissionMode="default")])
        assert store.load(sid)["session"]["permission"] == "default"
    finally: runtime.PROCS.pop(sid, None)


def test_claude_stored_mode_the_cli_lacks_runs_as_default(tmp_path, monkeypatch):
    sid = "oabcdef0123a"
    _live_claude(tmp_path, monkeypatch, sid, "auto", "2.1.333")
    runtime.PROCS.pop(sid, None)
    monkeypatch.setattr(runtime.subprocess, "run", lambda *a, **k: type("R", (), {"returncode": 0, "stdout": "  --permission-mode <m>  (choices: \"plan\")\n  --print\n"})())
    runtime.SCANNED.clear()
    cmd = runtime.command(sid, store.load(sid)["session"], resume=False)
    assert cmd[cmd.index("--permission-mode") + 1] == "default"


def test_plan_move_keeps_auto_of_a_terminal_started_without_the_flag(tmp_path, monkeypatch):
    sid_uuid = "66666666-7777-8888-9999-aaaaaaaaaaaa"
    conf = tmp_path / "claude-conf"
    (conf / "sessions").mkdir(parents=True)
    (conf / "sessions" / "4242.json").write_text(json.dumps(dict(pid=4242, sessionId=sid_uuid, cwd=str(tmp_path), version="2.1.333", status="idle")))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(conf))
    path = tmp_path / f"{sid_uuid}.jsonl"
    path.write_text("".join(json.dumps(e) + "\n" for e in [
        dict(type="user", cwd=str(tmp_path), permissionMode="default", message=dict(role="user", content="hi")),
        dict(type="user", cwd=str(tmp_path), permissionMode="auto", message=dict(role="user", content="go on")),
        dict(type="assistant", message=dict(model="claude-opus-5-5", content=[]))]))
    monkeypatch.setattr(runtime.transcripts, "transcript", lambda meta: path)
    monkeypatch.setattr(runtime, "commands", lambda pids: {4242: "claude"} if 4242 in pids else {})
    monkeypatch.setattr(runtime.subprocess, "run", lambda *a, **k: type("R", (), {"returncode": 0, "stdout": '  --permission-mode <m>  (choices: "auto", "plan")\n  --print\n'})())
    monkeypatch.setattr(runtime.shutil, "which", lambda name: str(path))
    runtime.SCANNED.clear()
    s = dict(session=dict(id="oabcdef0123b", provider="claude-code", provider_session=sid_uuid, origin="terminal", cwd=str(tmp_path), model=None, effort=None))
    plan = runtime.plan_move(s)
    assert plan["blocked"] is None and (plan["pid"], plan["permission"], plan["model"]) == (4242, "auto", "claude-opus-5-5")


def test_lan_pairs_each_device_over_https_and_disconnects_it(monkeypatch):
    """The home-network listener: off by default, HTTPS with this computer's own certificate, a link that pairs one device with a
    key of its own and then gives way to the next, its own Host only, no network changes from it, devices disconnected one by one or all, gone when switched off."""
    import hashlib, http.client, os, socket, ssl
    import pytest
    from ai_convos_orchestrate import server
    store.core.secure_dir(store.root())
    with socket.socket() as probe: probe.bind(("127.0.0.1", 0)); port = probe.getsockname()[1]
    for k, v in dict(token="main-token", port=port, lan=None, lan_ip=None, lan_on=False, lan_token=None, lan_error=None, devices={}, seen={}, live=__import__("collections").Counter(), fingerprint=None).items(): monkeypatch.setitem(server.SERVER, k, v)
    monkeypatch.setattr(server, "lan_address", lambda: "127.0.0.1")  # stands in for the Wi-Fi address; loopback is private too
    assert server.network(True)["lan"] is False and not server.SERVER["lan"]
    tls = ssl.create_default_context()
    tls.check_hostname, tls.verify_mode = False, ssl.CERT_NONE  # a phone's "continue anyway"
    def get(path, cookie=None, host=f"127.0.0.1:{port}", method="GET", body=None):
        c = http.client.HTTPSConnection("127.0.0.1", port, timeout=5, context=tls)
        c.request(method, path, body, {"Host": host, **({"Cookie": f"orchestrate={cookie}"} if cookie else {}), **({"X-Orchestrate": "1"} if body else {})})
        r = c.getresponse(); r.read()
        cert = c.sock.getpeercert(binary_form=True)
        c.close()
        return r.status, r.getheader("Set-Cookie") or "", cert
    def pair(link):
        status, cookie, _ = get(f"/?t={link}")
        assert status == 303 and "Secure" in cookie and "HttpOnly" in cookie
        return cookie.split(";")[0].split("=", 1)[1]
    try:
        server.set_network({"lan": True})
        link = server.SERVER["lan_token"]
        assert oct(os.stat(server.net_path()).st_mode & 0o777) == "0o600" and oct(os.stat(store.root()/"tls"/"key.pem").st_mode & 0o777) == "0o600"
        net = server.network(True)
        assert net["url"] == f"https://127.0.0.1:{port}/?t={link}" and "url" not in server.network(False) and "devices" not in server.network(False)
        status, _, cert = get("/")
        assert status == 200 and hashlib.sha256(cert).hexdigest() == net["fingerprint"].replace(":", "").lower()
        with pytest.raises((http.client.HTTPException, ConnectionError, OSError)):  # plain HTTP gets no answer
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=5); c.request("GET", "/"); c.getresponse()
        assert get("/?t=main-token")[0] == 403
        phone = pair(link)
        assert get(f"/?t={link}")[0] == 403 and get(f"/?t={link}", phone)[0] == 303  # used up, but a paired device still gets in
        tablet = pair(server.SERVER["lan_token"])
        assert len(server.SERVER["devices"]) == 2 and phone.split(".")[1] not in server.net_path().read_text()  # only hashes on disk
        assert get("/api/sessions", phone)[0] == 200 and get("/api/sessions", tablet)[0] == 200
        assert get("/api/sessions", link)[0] == 401 and get("/api/sessions", "main-token")[0] == 401 and get("/api/sessions")[0] == 401
        assert get("/api/sessions", phone, host=f"evil.example:{port}")[0] == 421  # DNS rebinding: only the address itself
        assert get("/api/network", phone, method="POST", body=b'{"lan": false}')[0] == 403 and server.SERVER["lan_on"]
        assert [d["name"] for d in server.network(True)["devices"]] == ["Device (browser)"] * 2
        server.set_network({"disconnect": phone.split(".")[0]})
        assert get("/api/sessions", phone)[0] == 401 and get("/api/sessions", tablet)[0] == 200
        server.set_network({"rotate": True})
        assert get(f"/?t={link}")[0] == 403 and get("/api/sessions", tablet)[0] == 200  # a new link keeps paired devices
        server.set_network({"disconnect": "all"})
        assert get("/api/sessions", tablet)[0] == 401 and not server.SERVER["devices"] and server.SERVER["lan_token"] != link
        server.set_network({"lan": False})
        assert server.SERVER["lan"] is None and server.net_settings()["lan"] is False
        with pytest.raises(ConnectionRefusedError): get("/")
    finally: server.SERVER["lan_on"] = False; server.lan_listen()


def test_device_names_from_user_agents():
    from ai_convos_orchestrate import server
    assert server.device_name("Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/15E148 Safari/604.1") == "iPhone (Safari)"
    assert server.device_name("Mozilla/5.0 (Linux; Android 15; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36") == "Android (Chrome)"
    assert server.device_name("Mozilla/5.0 (Linux; Android 14; SM-S918B) AppleWebKit/537.36 (KHTML, like Gecko) SamsungBrowser/26.0 Chrome/122.0 Mobile Safari/537.36") == "Android (Samsung Internet)"


def test_lan_address_is_private_or_none():
    from ai_convos_orchestrate import server
    import ipaddress
    ip = server.lan_address()
    assert ip is None or (ipaddress.ip_address(ip).is_private and not ipaddress.ip_address(ip).is_loopback)


def test_svg_results_are_served_inline_for_img_tags():
    from ai_convos_orchestrate import server
    assert server.SAFE_INLINE.match("image/svg+xml") and not server.SAFE_INLINE.match("image/svg") and not server.SAFE_INLINE.match("application/xml")

def test_context_fill_and_auto_compact_point(tmp_path, monkeypatch):
    """The context bar: tokens after the last main-chain reply against the model's window, the tick where Claude Code
    auto-compacts (settings over account defaults, gone when auto-compact is off) and from where it compacts when left idle,
    unknown right after a compaction; Codex too."""
    conf, cwd = tmp_path / "conf", tmp_path / "proj"
    (conf).mkdir(); (cwd / ".claude").mkdir(parents=True)
    (conf / ".claude.json").write_text(json.dumps({"cachedGrowthBookFeatures": {"tengu_glimmering_blanket": {"windows": {"claude-opus-5-5": 400000}}}}))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(conf))
    for k in ("CLAUDE_CODE_AUTO_COMPACT_WINDOW", "DISABLE_AUTO_COMPACT"): monkeypatch.delenv(k, raising=False)
    reply = lambda model, n, side=False: dict(type="assistant", isSidechain=side, timestamp="2026-12-10T07:00:00Z", message=dict(model=model, content=[], usage=dict(input_tokens=2, cache_read_input_tokens=n, cache_creation_input_tokens=1000, output_tokens=98)))
    path = tmp_path / "t.jsonl"
    write = lambda *es: path.write_text("".join(json.dumps(e) + "\n" for e in es))
    paths = {"claude-code": path, "codex": tmp_path / "rollout.jsonl"}
    monkeypatch.setattr(transcripts, "transcript", lambda meta: paths[meta["provider"]])
    meta = dict(provider="claude-code", provider_session="x", cwd=str(cwd))
    write(reply("claude-opus-5-5", 120000), reply("claude-haiku-5-5", 5, side=True))
    assert transcripts.context(meta) == dict(used=121100, window=1_000_000, compacts=367000, idle=200_000, idle_after=3240, at="2026-12-10T07:00:00Z", hour=False)
    (cwd / ".claude" / "settings.json").write_text(json.dumps({"modelSettings": {"claude-sonnet-4-5": {"autoCompactWindow": "150k"}}, "env": {"CLAUDE_CODE_IDLE_COMPACT_MIN_TOKENS": "120k"}}))
    write(reply("claude-sonnet-4-5", 50000), dict(type="system", subtype="compact_boundary"))
    assert transcripts.context(meta) | dict(at=None) == dict(used=None, window=200_000, compacts=117000, idle=120_000, idle_after=3240, at=None, hour=False)
    (conf / "settings.json").write_text(json.dumps({"autoCompactEnabled": False, "idleCompaction": False}))
    write(reply("claude-sonnet-4-5", 50000), dict(type="user", message=dict(content='"subtype":"compact_boundary" quoted')))
    assert transcripts.context(meta) | dict(at=None) == dict(used=51100, window=200_000, compacts=None, idle=None, idle_after=3240, at=None, hour=False)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    (tmp_path / "config.toml").write_text("model_auto_compact_token_limit = 220000\n")
    paths["codex"].write_text(json.dumps(dict(type="event_msg", payload=dict(type="token_count", info=dict(last_token_usage=dict(total_tokens=90000), model_context_window=258400)))) + "\n")
    assert transcripts.context(dict(provider="codex", provider_session="y", cwd=str(cwd))) == dict(used=90000, window=258400, compacts=220000)



def test_idle_compaction_of_sessions_started_here(monkeypatch):
    """Claude Code compacts idle conversations only in its terminal: the pump compacts a session started here once per idle spell,
    from minute 54 after the last reply until its one-hour cache expires, only from the idle threshold, and never while a limit
    holds, a turn runs, the setting is off or the cache was the five-minute one; the context bar shows idle compaction only then."""
    import datetime as dt
    from ai_convos_orchestrate import server
    ago = lambda m: (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=m)).isoformat()
    ctx = dict(used=250_000, window=1_000_000, compacts=367_000, idle=200_000, idle_after=3240, at=ago(55), hour=True)
    meta, on, sent = dict(id="oaaaaaaaaaaa", origin="gui", provider="claude-code"), dict(server.SETTINGS), []
    monkeypatch.setattr(transcripts, "context", lambda m: ctx)
    for name in ("holding", "limit"): monkeypatch.setattr(transcripts, name, lambda m: None)
    monkeypatch.setattr(runtime, "busy", lambda sid: False)
    monkeypatch.setattr(runtime, "compact", lambda sid, order: sent.append((sid, order)))
    monkeypatch.setattr(server, "compact_order", lambda sid: "/compact focus")
    monkeypatch.setattr(server, "settings", lambda: on)
    s = dict(closed=False, session=meta)
    due = lambda **change: (ctx.update(change), server.idle_due(meta["id"], s))[1]
    assert due() and not due(at=ago(50)) and not due(at=ago(61)) and not due(at=ago(55), used=150_000) and not due(used=250_000, hour=False)
    assert not due(hour=True, compacts=None) and not due(compacts=367_000, used=None) and due(used=250_000)
    monkeypatch.setattr(transcripts, "limit", lambda m: dict(text="limit")); assert not due()
    monkeypatch.setattr(transcripts, "limit", lambda m: None); monkeypatch.setattr(runtime, "busy", lambda sid: True); assert not due()
    monkeypatch.setattr(runtime, "busy", lambda sid: False)
    assert not server.idle_due(meta["id"], dict(closed=True, session=meta)) and not server.idle_due(meta["id"], dict(closed=False, session=meta | dict(origin="cli")))
    server.idle_compact(meta["id"], ctx["at"])
    assert sent == [(meta["id"], "/compact focus")] and not due()  # once per idle spell, even when the compaction was refused
    assert server.idle_view(meta)["idle"] == 200_000 and server.idle_view(meta | dict(origin="cli"))["idle"] == 200_000
    on["idle_compact"] = False
    assert not due(at=ago(56)) and server.idle_view(meta)["idle"] is None and ctx["idle"] == 200_000
    on["idle_compact"] = True; ctx["hour"] = False
    assert server.idle_view(meta)["idle"] is None and server.idle_view(meta | dict(origin="cli"))["idle"] == 200_000
    # near the 5-hour limit (idle_skip_full, needs the usage limits on) it waits; a full weekly limit or a past reset does not count
    ctx.update(hour=True, at=ago(57)); IDLED_before = set(server.IDLED); server.IDLED.clear()
    limits = lambda group, pct, resets=ago(-60): monkeypatch.setattr(transcripts, "usage", lambda share=True: dict(limits=[dict(group=group, percent=pct, resets=resets)]))
    limits("session", 92); assert not due()
    on["idle_skip_full"] = False; assert due()
    on.update(idle_skip_full=True, usage=False); assert due()
    on["usage"] = True; limits("session", 89); assert due()
    limits("weekly", 99); assert due()
    limits("session", 95, ago(5)); assert due()
    server.IDLED.update(IDLED_before)


def test_compaction_keeps_the_open_rows_in_view(monkeypatch):
    """/compact sent from here (Compact now, idle compaction) names the board's open rows and questions as its focus, unless
    compact_focus is off or nothing is open; finished rows stay out."""
    from ai_convos_orchestrate import server
    sid, on = "obbbbbbbbbbb", dict(server.SETTINGS)
    monkeypatch.setattr(server, "settings", lambda: on)
    store.emit(sid, "open", "user", "hi", session=dict(id=sid, title="T", provider="claude-code", provider_session=None, cwd="/w", origin="gui", parent=None))
    assert server.compact_order(sid) == "/compact"
    for iid, title, status in (("i1", "Build  the\nparser", "working"), ("i2", "Old work", "done"), ("i3", "Wait for review", "blocked")):
        store.emit(sid, "item", "agent", "", item=iid, parent=None, title=title, status=status, why="CI" if status == "blocked" else None)
    store.emit(sid, "ask", "agent", "Which?", ask="q1", target="i1", options=["A", "B"], multi=False, ask_kind="question", detail=None)
    order = server.compact_order(sid)
    assert order.startswith("/compact Keep in view") and 'i1 "Build the parser"' in order and 'i3 "Wait for review"' in order and "i2" not in order and "Open questions: q1" in order
    on["compact_focus"] = False
    assert server.compact_order(sid) == "/compact"

def test_usage_splits_each_limit_between_this_computers_sessions(tmp_path, monkeypatch):
    """Usage: the account's limits as Anthropic reports them, each split between the Claude Code sessions that spent it in the
    limit's window: requests weighted at price ratios and counted once, subagents to their session, a per-model limit to that
    model's requests only, a transcript read on from where it ended."""
    import time as clock, datetime as dt
    projects = tmp_path / "conf" / "projects" / "-p"
    (projects / "aaaa" / "subagents").mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "conf"))
    now = clock.time()
    at = lambda ago: dt.datetime.fromtimestamp(now - ago, dt.timezone.utc).isoformat()
    req = lambda rid, model, ago, out=0, read=0, hour=0: dict(type="assistant", requestId=rid, timestamp=at(ago), cwd="/w/app", message=dict(model=model, usage=dict(input_tokens=100, output_tokens=out, cache_read_input_tokens=read, cache_creation_input_tokens=hour, cache_creation=dict(ephemeral_1h_input_tokens=hour))))
    lines = lambda *es: "".join(json.dumps(e) + "\n" for e in es)
    # aaaa: 100 + 5*20 = 200 Opus-weighted (x5 = 1000), logged twice as Claude Code does; its subagent 1000 more on Haiku (x1)
    (projects / "aaaa.jsonl").write_text(lines(req("r1", "claude-opus-5-5", 600, out=20), req("r1", "claude-opus-5-5", 600, out=20), req("old", "claude-opus-5-5", 6 * 3600, out=10**6)))
    (projects / "aaaa" / "subagents" / "agent-1.jsonl").write_text(lines(req("r2", "claude-haiku-5-5", 300, read=9000)))
    # bbbb: 100 + 0.1*5000 + 2*700 = 2000 Sonnet-weighted (x3 = 6000), the last line still being written
    (projects / "bbbb.jsonl").write_text(lines(req("r3", "claude-sonnet-5-5", 60, read=5000, hour=700)) + '{"type":"assistant"')
    reset = lambda ago: dt.datetime.fromtimestamp(now + ago, dt.timezone.utc).isoformat()
    monkeypatch.setattr(transcripts, "LIMITS", dict(at=now + 1e6, next=now + 1e6, fails=0, updated=None, busy=False, error=None, limits=[
        dict(kind="session", group="session", scope=None, percent=40.0, resets=reset(3600)), dict(kind="weekly_scoped", group="weekly", scope="Sonnet", percent=10.0, resets=reset(86400)), dict(kind="monthly", group="monthly", scope=None, percent=3.0, resets=None)]))
    monkeypatch.setattr(transcripts, "SPENT", {}); monkeypatch.setattr(transcripts, "USAGE", {})
    five, week, other = transcripts.usage()["limits"]
    assert five["sessions"] == [dict(session="bbbb", cwd="/w/app", share=0.75, points=30.0), dict(session="aaaa", cwd="/w/app", share=0.25, points=10.0)]
    assert week["sessions"] == [dict(session="bbbb", cwd="/w/app", share=1.0, points=10.0)] and other["sessions"] == []
    with (projects / "aaaa.jsonl").open("a") as f: f.write(lines(req("r4", "claude-opus-5-5", 30, out=1180)))  # 6000 x5 = 30000 more
    monkeypatch.setattr(transcripts, "USAGE", {})
    assert [(x["session"], x["share"]) for x in transcripts.usage()["limits"][0]["sessions"]] == [("aaaa", 0.8421), ("bbbb", 0.1579)]


def test_compact_now_sends_claude_codes_own_slash_command_between_turns(tmp_path):
    """Compact now: /compact on a Claude Code agent's stdin as its own user message, refused mid-turn and for other agents."""
    import pytest
    sid = "oabcdef0c0de"
    meta = dict(id=sid, title="T", provider="claude-code", provider_session="55555555-6666-7777-8888-99999999c0de", model="claude-opus-5-5", effort=None, permission="default", cwd=str(tmp_path), origin="gui", parent=None, skills=["orchestrate"])
    store.emit(sid, "open", "user", "hello", session=meta)
    q, live = queue.SimpleQueue(), type("P", (), {"poll": lambda self: None, "wait": lambda self: 0})()
    runtime.PROCS[sid] = p = dict(pid=99999, proc=live, busy=True, stdin=object(), outbox=q, given={}, provider="claude-code")
    try:
        with pytest.raises(runtime.Busy): runtime.compact(sid)
        p["busy"] = False
        runtime.compact(sid)
        assert json.loads(q.get_nowait().decode()) == {"type": "user", "message": {"role": "user", "content": [{"type": "text", "text": "/compact"}]}} and p["busy"] is True
    finally: runtime.PROCS.pop(sid, None)
    store.emit(sid, "meta", "orchestrate", changes=dict(provider="codex"))
    with pytest.raises(ValueError, match="Claude Code"): runtime.compact(sid)


def test_usage_backs_off_after_errors(monkeypatch):
    import email.message, io, urllib.error
    def limited(after=None):
        headers = email.message.Message()
        if after is not None: headers["Retry-After"] = after
        raise urllib.error.HTTPError("https://api.anthropic.com/api/oauth/usage", 429, "Too Many Requests", headers, io.BytesIO())
    answers = iter([lambda: limited("600"), limited, lambda: limited("0"), lambda: io.BytesIO(b'{"five_hour": {"utilization": 12, "resets_at": null}}')])
    monkeypatch.setattr(transcripts, "LIMITS", dict(at=0, next=0, fails=0, updated=None, busy=False, limits=None, error=None))
    monkeypatch.setattr(transcripts, "login", lambda: "token")
    monkeypatch.setattr(transcripts.urllib.request, "urlopen", lambda req, timeout: next(answers)())
    waits = []
    for _ in range(4): (transcripts.fetch_limits(), waits.append(round(transcripts.LIMITS["next"] - transcripts.time.time())))
    assert waits[:3] == [600, 240, 480] and transcripts.LIMITS["updated"] and waits[3] == 60  # Retry-After when it names a wait, else doubling from the failures so far; success resets
    assert transcripts.LIMITS["fails"] == 0 and transcripts.LIMITS["error"] is None and transcripts.LIMITS["limits"][0]["percent"] == 12
