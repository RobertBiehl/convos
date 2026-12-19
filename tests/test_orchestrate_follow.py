"""One-shot item follow-ups use the ordinary notice path and archive."""
import json
from typer.testing import CliRunner
from ai_convos_orchestrate import app, server, store

def session(tmp_path):
    runner = CliRunner()
    sid = json.loads(runner.invoke(app, ["--json", "join", "--title", "Review", "--provider", "codex", "--provider-session", "review", "--cwd", str(tmp_path)]).stdout)["session"]
    def run(*args, ok=True):
        result = runner.invoke(app, ["-s", sid, "--json", *args])
        assert (result.exit_code == 0) == ok, (result.exception, result.output)
        if ok: return json.loads(result.stdout)
    run("add", "Review build")
    return sid, run

def test_time_replay_and_race(tmp_path, monkeypatch):
    sid, run = session(tmp_path)
    for invalid in ("2020-01-01T10:00:00Z", "2040-01-01T10:00:00", "0m"):
        run("set", "i1", "--wake", invalid, ok=False)
    run("set", "i1", "--wake", "2040-01-01T10:00:00+02:00", "--eta", "2040-01-02T10:00Z")
    assert not server.due_wakes(store.rebuild(sid))
    monkeypatch.setattr(store, "now", lambda: "2040-01-01T08:00:00.000+00:00")
    due = server.due_wakes(store.load(sid))
    assert due == [("i1", {"at":"2040-01-01T08:00:00.000+00:00"})]
    run("set", "i1", "--wake", "none")
    server.wake_items(sid, due)
    assert not store.pending(store.load(sid))
    run("set", "i1", "--wake", "2040-01-01T09:00Z")
    monkeypatch.setattr(store, "now", lambda: "2040-01-01T09:01:00.000+00:00")
    due = server.due_wakes(store.rebuild(sid))
    server.wake_items(sid, due)
    server.wake_items(sid, due)
    state = store.rebuild(sid)
    assert not server.due_wakes(state) and state["items"]["i1"]["eta"]
    assert len(store.pending(state)) == 1
    run("inbox")
    assert not store.pending(store.rebuild(sid))

def test_event_once_and_scope(tmp_path):
    sid, run = session(tmp_path)
    def watch(): return run("set", "i1", "--wake", "event")["changes"]["wake"]["key"]
    old, key = watch(), watch()
    run("add", "Other")
    run("--scope", "i2", "signal", "i1", key, ok=False)
    assert not run("signal", "i1", old)["queued"]
    assert run("signal", "i1", key)["queued"]
    assert not run("signal", "i1", key)["queued"]
    assert len(store.pending(store.rebuild(sid))) == 1
    key = watch()
    run("set", "i1", "--status", "done")
    run("set", "i1", "--wake", "event", ok=False)
    run("set", "i1", "--status", "planned")
    assert not run("signal", "i1", key)["queued"]
    key = watch()
    store.emit(sid, "close", "user")
    store.emit(sid, "reopen", "user")
    assert not run("signal", "i1", key)["queued"]

def test_delivery_through_existing_channel(tmp_path, monkeypatch):
    sid, run = session(tmp_path)
    key = run("set", "i1", "--wake", "event")["changes"]["wake"]["key"]
    run("signal", "i1", key)
    state = store.rebuild(sid)
    monkeypatch.setattr(server.transcripts, "holding", lambda _: False)
    monkeypatch.setattr(server.channels, "reachable", lambda _: False)
    assert not server.retry_delivery(sid, state)
    store.emit(sid, "meta", "orchestrate", changes={"origin": "gui"})
    state = store.load(sid)
    monkeypatch.setattr(server.transcripts, "limit", lambda _: None)
    monkeypatch.setattr(server.runtime, "busy", lambda _: True)
    assert not server.retry_delivery(sid, state)
    monkeypatch.setattr(server.runtime, "busy", lambda _: False)
    assert server.retry_delivery(sid, state)
    messages = []
    monkeypatch.setattr(server.runtime, "start", lambda sid, text, **_: messages.append(text))
    server.runtime.deliver(sid)
    server.runtime.deliver(sid)
    assert len(messages) == 1 and "orchestrate notice" in messages[0] and key not in messages[0]
    assert not store.pending(store.rebuild(sid))
