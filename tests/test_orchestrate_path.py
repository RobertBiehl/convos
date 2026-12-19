import os, shutil
from ai_convos_orchestrate import runtime, server, store

# Regression (15 and 19 Dec 2026): a server restarted from a bare environment had PATH=/usr/bin:/bin, so agy and claude
# were not found; starts failed with FileNotFoundError, silently, and rtarch2 never came back after its quota reset.

def tools(tmp_path, *names):
    (d := tmp_path/"tools").mkdir(exist_ok=True)
    for n in names: ((t := d/n).write_text("#!/bin/sh\n"), t.chmod(0o755))
    return d

def test_bare_server_takes_the_login_shells_path(tmp_path, monkeypatch):
    d = tools(tmp_path, "agy", "claude")
    (shell := tmp_path/"zsh").write_text(f'#!/bin/sh\nprintf %s "{d}:/usr/bin" > "$4"\n')  # called as SHELL -ilc CMD path FILE
    shell.chmod(0o755)
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    monkeypatch.setenv("SHELL", str(shell))
    assert shutil.which("agy") is None
    runtime.login_path()
    assert shutil.which("agy") == str(d/"agy") and shutil.which("claude") == str(d/"claude")
    assert os.environ["PATH"].split(":")[:3] == [str(d), "/usr/bin", "/bin"] and "/opt/homebrew/bin" in os.environ["PATH"]

def test_a_start_that_cannot_find_its_tool_shows_why_and_retries_once_found(tmp_path, monkeypatch):
    sid = store.new_id()
    store.emit(sid, "open", "user", "p", session=dict(id=sid, title="t", provider="antigravity", provider_session="11111111-2222-3333-4444-555555555555", cwd=str(tmp_path), origin="gui", parent=None, model="m"))
    store.emit(sid, "comment", "user", "hello?", target=None, reply_to=None)
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    assert runtime.deliver(sid) == "pending"
    seq = store.load(sid)["seq"]
    assert runtime.deliver(sid) == "pending" and (s := store.load(sid))["seq"] == seq  # a reason already shown is not written again
    assert s["runtime"]["error"] == "cannot start: No such file or directory: agy" and [p["id"] for p in store.pending(s)] == ["c1"]
    assert not server.retry_delivery(sid, s)
    monkeypatch.setenv("PATH", f"{tools(tmp_path, 'agy')}:/usr/bin:/bin")
    assert server.retry_delivery(sid, store.load(sid))
