import json

from typer.testing import CliRunner

from ai_convos_orchestrate import app, runtime, server, store, transcripts


def scratch():
    sid = store.new_id()
    store.emit(sid, "open", "user", "private prompt", session=dict(id=sid, title="Private board", provider="codex", provider_session="private-thread", cwd="/private/checkout", origin="gui", parent=None))
    for title, parent in [("Pilot", None), ("Child", "i1"), ("Private sibling", None)]:
        store.emit(sid, "item", "agent", parent=parent, title=title, status="planned")
    for kind, target, body in [("question", "i2", "Proceed?"), ("permission", "i2", "Private permission"), ("action", "i1", "Private action"), ("question", "i3", "Private question")]:
        store.emit(sid, "ask", "agent", body, ask_kind=kind, target=target, options=["Yes", "No"], multi=False, detail="Private detail")
    return sid


def invoke(sid, *args, scope="i1", body=""):
    return CliRunner().invoke(app, ["-s", sid, "--scope", scope, *args], input=body)


def val(out):
    assert out.exit_code == 0, (out.output, out.exception)
    return json.loads(out.stdout)


def test_steering_cli_scopes_projection_and_rejects_bad_writes():
    sid = scratch()
    before = store.load(sid)
    path = store.sdir(sid)
    files = sorted(path.iterdir())
    view = val(invoke(sid, "steering-status"))
    assert view == val(invoke(sid, "steering-status"))
    assert [(i["id"], i["parent"], i["status"]) for i in view["items"]] == [("i1", None, "input"), ("i2", "i1", "input")]
    assert view["questions"] == [dict(id="q1", target="i2", text="Proceed?", options=["Yes", "No"], multi=False)]
    assert "private" not in json.dumps(view).lower() and sorted(path.iterdir()) == files
    for args, body in [
        (["--on", "i3"], "out of scope"), (["--answer", "q4", "--choice", "Yes"], ""),
        (["--answer", "q2", "--choice", "Yes"], ""), (["--answer", "q3", "--choice", "Yes"], ""),
        (["--answer", "q1", "--choice", "Unknown"], ""), (["--answer", "q1", "--choice", "Yes", "--choice", "Yes"], ""),
        (["--answer", "q1"], "choice required"), (["--on", "i2"], ""),
    ]:
        assert invoke(sid, "steer", *args, body=body).exit_code == 1
    assert invoke("../../other", "steering-status").exit_code == 1
    assert invoke(sid, "steering-status", scope="i99").exit_code == 1
    assert CliRunner().invoke(app, ["--scope", "i1", "steering-status"], env={"CONVOS_ORCHESTRATE_SESSION": sid}).exit_code == 1
    assert store.load(sid) == before
    store.emit(sid, "close", "user")
    closed = store.load(sid)
    assert invoke(sid, "steer", "--on", "i1", body="too late").exit_code == 1
    assert invoke(sid, "steer", "--answer", "q1", "--choice", "Yes").exit_code == 1
    assert store.load(sid) == closed and val(invoke(sid, "steering-status"))["questions"] == []


def test_steering_delivers_via_existing_pump_and_survives_rebuild(tmp_path, monkeypatch):
    sid = scratch()
    body = "  Keep going\non the pilot.\n"
    assert val(invoke(sid, "steer", "--on", "i2", body=body))["receipt"] == {"id": "c1", "delivery": "queued"}
    assert val(invoke(sid, "steer", "--answer", "q1", "--choice=Yes"))["receipt"] == {"id": "q1", "delivery": "queued"}
    assert invoke(sid, "steer", "--answer", "q1", "--choice=Yes").exit_code == 1
    assert invoke(sid, "steering-status", "--receipt", "c1", scope="i3").exit_code == 1
    (store.sdir(sid) / "view.json").unlink()
    s = store.load(sid)
    assert [(p["id"], p["type"]) for p in store.pending(s)] == [("c1", "comment"), ("q1", "answer")]
    assert s["comments"]["c1"]["actor"] == s["asks"]["q1"]["answer"]["actor"] == "user"
    assert s["comments"]["c1"]["text"] == body
    log = tmp_path / "test-transcript.jsonl"
    monkeypatch.setattr(transcripts, "transcript", lambda _: log if log.exists() else None)
    assert val(invoke(sid, "steering-status", "--receipt", "c1"))["receipt"]["delivery"] == "queued"
    monkeypatch.setattr(runtime, "busy", lambda _: True)
    monkeypatch.setattr(transcripts, "holding", lambda _: False)
    monkeypatch.setattr(transcripts, "limit", lambda _: None)
    assert not server.retry_delivery(sid, s)
    monkeypatch.setattr(runtime, "busy", lambda _: False)
    assert server.retry_delivery(sid, s)
    messages = []
    monkeypatch.setattr(runtime, "start", lambda sid, text: messages.append(text))
    assert runtime.deliver(sid) == "stdin"
    assert len(messages) == 1 and "Keep going" in messages[0] and "Yes" in messages[0]
    assert runtime.deliver(sid) is None
    assert val(invoke(sid, "steering-status", "--receipt", "c1"))["receipt"]["delivery"] == "sent"
    log.write_text(json.dumps({"text": f"[orchestrate] 1 new from the user (session {sid}):\n- c1 user comment: test"}) + "\n")
    assert val(invoke(sid, "steering-status", "--receipt", "c1"))["receipt"]["delivery"] == "received"
    assert val(invoke(sid, "steering-status", "--receipt", "q1"))["receipt"]["delivery"] == "sent"
    assert not (store.root() / "heard.json").exists()
