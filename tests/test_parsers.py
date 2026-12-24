"""Tests for local file format parsers."""

import pytest, json, tempfile, zipfile
from pathlib import Path
from datetime import datetime

@pytest.mark.parametrize('source',['codex','claude-code'])
def test_provider_ids_survive_path_changes_and_inserted_unparsed_events(tmp_path,source):
    from ai_convos import cli
    events=([{'type':'session_meta','payload':{'id':'session'}},{'type':'response_item','payload':{'type':'message','id':'message','role':'user','content':[{'type':'input_text','text':'hello'}]}},{'type':'response_item','payload':{'type':'function_call','call_id':'call','name':'test','arguments':'{}'}}] if source=='codex' else [{'type':'system','sessionId':'session'},{'type':'user','uuid':'message','message':{'content':'hello'}},{'type':'assistant','uuid':'tool-message','parentUuid':'message','message':{'content':[{'type':'tool_use','id':'call','name':'test','input':{}}]}}])
    parser=cli.parse_codex_session if source=='codex' else cli.parse_claude_code_session
    first,second=tmp_path/'original.jsonl',tmp_path/'moved.jsonl'
    first.write_text('\n'.join(map(json.dumps,events)))
    second.write_text('\n'.join(map(json.dumps,[events[0],{'type':'ignored-event'},*events[1:]])))
    a,b=parser(first),parser(second)
    assert a['conv']['id']==b['conv']['id']==cli.gen_id(source,'session')
    assert [m['id'] for m in a['msgs']]==[m['id'] for m in b['msgs']]
    assert [t['id'] for t in a['tools']]==[t['id'] for t in b['tools']]

@pytest.mark.parametrize('source',['codex','claude-code'])
def test_idless_messages_use_original_record_index_and_keep_assigned_ids(tmp_path,source):
    from ai_convos import cli
    events=([{'type':'session_meta','payload':{'id':'session'}},{'type':'ignored'},{'type':'response_item','payload':{'type':'message','role':'user','content':[{'type':'input_text','text':'hello'}]}}] if source=='codex' else [{'type':'system','sessionId':'session'},{'type':'ignored'},{'type':'user','message':{'content':'hello'}}])
    path=tmp_path/'session.jsonl'
    path.write_text('\n'.join(map(json.dumps,events)))
    parser=cli.parse_codex_session if source=='codex' else cli.parse_claude_code_session
    row=parser(path)
    cid=row['conv']['id']
    assert row['msgs'][0]['id']==cli.gen_id(source,f'{cid}:2')
    assert parser(path,{(source,'session'):cid,(source,cid,'message',2):'already-assigned'})['msgs'][0]['id']=='already-assigned'


# ---- Claude Code JSONL Parser Tests ----

class TestClaudeCodeParser:
    """Tests for parsing Claude Code session JSONL files."""

    def test_parse_basic_session(self, tmp_path):
        """Parse a minimal Claude Code session."""
        from ai_convos.cli import parse_claude_code

        session_dir = tmp_path / ".claude" / "projects" / "-test-project"
        session_dir.mkdir(parents=True)

        jsonl = session_dir / "session-123.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "system", "timestamp": "2024-01-01T00:00:00Z", "sessionId":"session-123", "cwd": "/test", "gitBranch": "main", "version":"2.1.9", "entrypoint":"cli"}),
            json.dumps({"type": "human", "timestamp": "2024-01-01T00:00:01Z", "message": {"content": "Hello"}}),
            json.dumps({"type": "assistant", "timestamp": "2024-01-01T00:00:02Z", "message": {"model":"claude-opus-4-8", "content": [{"type": "text", "text": "Hi there!"}]}}),
        ]))

        result = parse_claude_code(tmp_path / ".claude" / "projects")

        assert len(result.convs) == 1
        assert len(result.msgs) == 2
        assert result.convs[0]["cwd"] == "/test"
        assert result.convs[0]["git_branch"] == "main"
        assert result.msgs[0]["role"] == "user"
        assert result.msgs[1]["role"] == "assistant" and result.msgs[1]["model"] == "claude-opus-4-8"
        assert result.convs[0]["model"] == "claude-opus-4-8"
        assert json.loads(result.convs[0]["metadata"]) == {"session_id":"session-123","session_kind":"main","session_kind_evidence":"inferred","originator":"cli","client_version":"2.1.9","capture_mode":"transcript","timestamp_basis":"utc"}

    def test_subagent_session_metadata_is_normalized(self,tmp_path):
        from ai_convos.cli import parse_claude_code
        sessions=tmp_path/".claude/projects/-test/root/subagents"; sessions.mkdir(parents=True); (sessions/"agent-child.jsonl").write_text("\n".join(json.dumps(x) for x in [
            {"type":"system","timestamp":"2026-01-01T00:00:00Z","sessionId":"root","agentId":"child","isSidechain":True,"cwd":"/repo","gitBranch":"main","version":"2.1.9"},
            {"type":"user","timestamp":"2026-01-01T00:00:01Z","message":{"content":"inspect"}},
            {"type":"assistant","timestamp":"2026-01-01T00:00:02Z","message":{"model":"claude-opus-4-8","content":[{"type":"text","text":"done"}]}}]))
        conv=parse_claude_code(tmp_path/".claude/projects").convs[0]; meta=json.loads(conv["metadata"])
        assert (conv["cwd"],conv["git_branch"],conv["model"]) == ("/repo","main","claude-opus-4-8") and meta == {"session_id":"child","parent_session_id":"root","session_kind":"subagent","session_kind_evidence":"exact","agent_id":"child","client_version":"2.1.9","capture_mode":"transcript","timestamp_basis":"utc"}

    def test_parent_thread_tree(self, tmp_path):
        """parentUuid chains become parent_id links; roots and unknown parents stay NULL."""
        from ai_convos.cli import parse_claude_code

        session_dir = tmp_path / ".claude" / "projects" / "-test"
        session_dir.mkdir(parents=True)
        (session_dir / "s.jsonl").write_text("\n".join([
            json.dumps({"type": "human", "uuid": "u-1", "parentUuid": None, "timestamp": "2024-01-01T00:00:00Z", "message": {"content": "Hello"}}),
            json.dumps({"type": "assistant", "uuid": "a-1", "parentUuid": "u-1", "timestamp": "2024-01-01T00:00:01Z", "message": {"content": [{"type": "text", "text": "Hi"}]}}),
            json.dumps({"type": "human", "uuid": "u-2", "parentUuid": "a-1", "timestamp": "2024-01-01T00:00:02Z", "message": {"content": "Branch A"}}),
            json.dumps({"type": "human", "uuid": "u-3", "parentUuid": "a-1", "timestamp": "2024-01-01T00:00:03Z", "message": {"content": "Branch B (regenerated)"}}),
        ]))

        msgs = parse_claude_code(tmp_path / ".claude" / "projects").msgs
        by_content = {m["content"]: m for m in msgs}
        assert by_content["Hello"]["parent_id"] is None
        assert by_content["Hi"]["parent_id"] == by_content["Hello"]["id"]
        assert by_content["Branch A"]["parent_id"] == by_content["Hi"]["id"]
        assert by_content["Branch B (regenerated)"]["parent_id"] == by_content["Hi"]["id"]

    def test_empty_source_parent_is_retained_for_thread_topology(self,tmp_path):
        import duckdb
        from ai_convos import cli
        root=tmp_path/".claude/projects/-test"; root.mkdir(parents=True); (root/"s.jsonl").write_text("\n".join(map(json.dumps,[{"type":"human","uuid":"empty","message":{"content":""}},{"type":"assistant","uuid":"kept","parentUuid":"empty","message":{"content":"done"}}]))); result=cli.parse_claude_code(tmp_path/".claude/projects"); db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,result)
        assert len(result.msgs)==2 and result.msgs[1]["parent_id"]==result.msgs[0]["id"] and db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]==2

    def test_parse_thinking_blocks(self, tmp_path):
        """Parse session with thinking blocks."""
        from ai_convos.cli import parse_claude_code

        session_dir = tmp_path / ".claude" / "projects" / "-test"
        session_dir.mkdir(parents=True)

        jsonl = session_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "assistant", "timestamp": "2024-01-01T00:00:00Z", "message": {"content": [
                {"type": "thinking", "thinking": "Let me think about this..."},
                {"type": "text", "text": "Here's my answer."}
            ]}}),
        ]))

        result = parse_claude_code(tmp_path / ".claude" / "projects")

        assert len(result.msgs) == 1
        assert result.msgs[0]["thinking"] == "Let me think about this..."
        assert result.msgs[0]["content"] == "Here's my answer."

    def test_parse_tool_calls(self, tmp_path):
        """Parse session with tool calls."""
        from ai_convos.cli import parse_claude_code

        session_dir = tmp_path / ".claude" / "projects" / "-test"
        session_dir.mkdir(parents=True)

        jsonl = session_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "assistant", "timestamp": "2024-01-01T00:00:00Z", "message": {"content": [
                {"type": "tool_use", "name": "Read", "input": {"file_path": "/test.py"}},
                {"type": "text", "text": "Let me read that file."}
            ]}}),
        ]))

        result = parse_claude_code(tmp_path / ".claude" / "projects")

        assert len(result.tools) == 1
        assert result.tools[0]["tool_name"] == "Read"

    def test_tool_results_merge_into_their_invocation(self,tmp_path):
        from ai_convos.cli import parse_claude_code
        session=tmp_path/".claude/projects/-test"; session.mkdir(parents=True); (session/"s.jsonl").write_text("\n".join(json.dumps(x) for x in [
            {"type":"assistant","timestamp":"2026-01-01T00:00:00Z","message":{"content":[{"type":"tool_use","id":"call-1","name":"Read","input":{"file_path":"x"}}]}},
            {"type":"user","timestamp":"2026-01-01T00:00:01Z","message":{"content":[{"type":"tool_result","tool_use_id":"call-1","content":"body"}]}}]))
        result=parse_claude_code(tmp_path/".claude/projects"); assert len(result.tools)==1 and result.tools[0]["status"]=="complete" and json.loads(result.tools[0]["output"])=="body"

    def test_parse_file_edits(self, tmp_path):
        """Parse session with file edits."""
        from ai_convos.cli import parse_claude_code

        session_dir = tmp_path / ".claude" / "projects" / "-test"
        session_dir.mkdir(parents=True)

        jsonl = session_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "assistant", "timestamp": "2024-01-01T00:00:00Z", "message": {"content": [
                {"type": "tool_use", "id":"write-1", "name": "Write", "input": {"file_path": "/test.py", "content": "print('hello')"}},
                {"type": "text", "text": "Created file."}
            ]}}),
            json.dumps({"type":"user","timestamp":"2024-01-01T00:00:30Z","message":{"content":[{"type":"tool_result","tool_use_id":"write-1","content":"ok","is_error":False}]}}),
            json.dumps({"type": "assistant", "timestamp": "2024-01-01T00:01:00Z", "message": {"content": [
                {"type": "tool_use", "id":"edit-1", "name": "Edit", "input": {"file_path": "/test.py", "old_string": "print('hello')", "new_string": "print('world')"}},
                {"type": "text", "text": "Updated file."}
            ]}}), json.dumps({"type":"user","timestamp":"2024-01-01T00:01:30Z","message":{"content":[{"type":"tool_result","tool_use_id":"edit-1","content":"ok","is_error":False}]}}),
        ]))

        result = parse_claude_code(tmp_path / ".claude" / "projects")

        assert len(result.edits) == 2
        assert result.edits[0]["file_path"] == "/test.py"
        assert result.edits[0]["edit_type"] == "write"
        assert result.edits[0]["old_content"] is None
        assert result.edits[1]["edit_type"] == "edit"
        assert result.edits[1]["content"] == "print('world')"
        assert result.edits[1]["old_content"] == "print('hello')"
        assert {v["status"] for v in result.edit_evidence} == {"confirmed"}
        assert {v["tool_call_id"] for v in result.edit_evidence} == {t["id"] for t in result.tools if t["tool_name"] in ("Write","Edit")}

    def test_tool_only_turns_keep_message_rows(self, tmp_path):
        """Tool-only assistant turns produce message rows so tools/edits are not orphaned."""
        from ai_convos.cli import parse_claude_code

        session_dir = tmp_path / ".claude" / "projects" / "-test"
        session_dir.mkdir(parents=True)

        jsonl = session_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "user", "timestamp": "2024-01-01T00:00:00Z", "message": {"content": "edit the file"}}),
            json.dumps({"type": "assistant", "timestamp": "2024-01-01T00:00:01Z", "message": {"content": [
                {"type": "tool_use", "name": "Edit", "input": {"file_path": "/t.py", "old_string": "a", "new_string": "b"}}
            ]}}),
        ]))

        result = parse_claude_code(tmp_path / ".claude" / "projects")

        msg_ids = {m["id"] for m in result.msgs}
        assert len(result.msgs) == 2  # tool-only assistant turn included despite empty text
        assert all(t["message_id"] in msg_ids for t in result.tools)
        assert result.edits == []

    def test_failed_edit_result_retains_tool_but_not_canonical_edit(self,tmp_path):
        from ai_convos.cli import parse_claude_code
        session=tmp_path/".claude/projects/-test"; session.mkdir(parents=True); (session/"s.jsonl").write_text("\n".join(map(json.dumps,[{"type":"assistant","message":{"content":[{"type":"tool_use","id":"e1","name":"Edit","input":{"file_path":"x.py","old_string":"a","new_string":"b"}}]}},{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"e1","content":"permission denied","is_error":True}]}}])))
        result=parse_claude_code(tmp_path/".claude/projects"); assert len(result.tools)==1 and result.tools[0]["status"]=="failed" and result.edits==[]

    def test_empty_session_skipped(self, tmp_path):
        """Empty sessions (no messages) are skipped."""
        from ai_convos.cli import parse_claude_code

        session_dir = tmp_path / ".claude" / "projects" / "-test"
        session_dir.mkdir(parents=True)

        jsonl = session_dir / "session.jsonl"
        jsonl.write_text(json.dumps({"type": "system", "timestamp": "2024-01-01T00:00:00Z"}))

        result = parse_claude_code(tmp_path / ".claude" / "projects")

        assert len(result.convs) == 0


# ---- Codex Parser Tests ----

class TestCodexParser:
    """Tests for parsing Codex session JSONL files."""

    def test_parse_basic_session(self, tmp_path):
        """Parse a minimal Codex session."""
        from ai_convos.cli import parse_codex

        sessions_dir = tmp_path / ".codex" / "sessions" / "2024" / "01"
        sessions_dir.mkdir(parents=True)

        jsonl = sessions_dir / "session-123.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "session_meta", "timestamp": "2024-01-01T00:00:00Z", "payload": {"id":"provider-123", "cwd": "/test", "model_provider": "openai", "originator":"codex-tui", "cli_version":"0.116.0", "git":{"branch":"main","commit_hash":"abc","repository_url":"https://example.com/repo.git"}}}),
            json.dumps({"type":"turn_context","timestamp":"2024-01-01T00:00:00Z","payload":{"model":"gpt-5.6-sol"}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:01Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Hello"}]}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:02Z", "payload": {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Hi!"}]}}),
        ]))

        result = parse_codex(tmp_path / ".codex")

        assert len(result.convs) == 1
        assert len(result.msgs) == 2
        assert result.convs[0]["cwd"] == "/test"
        assert (result.convs[0]["model"],result.convs[0]["git_branch"]) == ("gpt-5.6-sol","main")
        assert {m["model"] for m in result.msgs} == {"gpt-5.6-sol"}
        assert json.loads(result.convs[0]["metadata"]) == {"session_id":"provider-123","session_kind":"main","session_kind_evidence":"inferred","originator":"codex-tui","client_version":"0.116.0","capture_mode":"transcript","timestamp_basis":"utc","git_repository":"https://example.com/repo.git","git_commit":"abc"}

    def test_subagent_session_metadata_is_normalized(self,tmp_path):
        from ai_convos.cli import parse_codex
        sessions=tmp_path/".codex/sessions"; sessions.mkdir(parents=True); spawn={"thread_spawn":{"parent_thread_id":"root","agent_nickname":"Ada","agent_role":"explorer","depth":1}}
        (sessions/"child.jsonl").write_text("\n".join(json.dumps(x) for x in [
            {"type":"session_meta","timestamp":"2026-01-01T00:00:00Z","payload":{"id":"child","cwd":"/repo","source":{"subagent":spawn},"cli_version":"0.116.0"}},
            {"type":"turn_context","timestamp":"2026-01-01T00:00:00Z","payload":{"model":"gpt-5.6-luna"}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"inspect"}]}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}]))
        conv=parse_codex(tmp_path/".codex").convs[0]; meta=json.loads(conv["metadata"])
        assert conv["model"] == "gpt-5.6-luna" and meta == {"session_id":"child","parent_session_id":"root","session_kind":"subagent","session_kind_evidence":"exact","agent_name":"Ada","agent_role":"explorer","agent_depth":1,"client_version":"0.116.0","capture_mode":"transcript","timestamp_basis":"utc"}

    def test_review_subagent_string_is_normalized(self,tmp_path):
        from ai_convos import cli
        session=tmp_path/".codex/sessions/review.jsonl"; session.parent.mkdir(parents=True); session.write_text("\n".join(json.dumps(x) for x in [
            {"type":"session_meta","payload":{"id":"review","cwd":"/repo","source":{"subagent":"review"}}},
            {"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"review"}]}},
            {"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}]))
        meta=json.loads(cli.parse_codex(tmp_path/".codex").convs[0]["metadata"]); assert meta["session_id"]=="review" and meta["session_kind"]=="subagent" and meta["agent_role"]=="review"

    def test_irrelevant_events_are_streamed_without_shifting_ids_or_timestamps(self,tmp_path):
        from ai_convos import cli
        session=tmp_path/".codex/sessions/stream.jsonl"; session.parent.mkdir(parents=True); session.write_text("\n".join(json.dumps(x) for x in [
            {"type":"session_meta","timestamp":"2026-01-01T00:00:00Z","payload":{"id":"stream"}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"reasoning","summary":[],"content":"x"*10000}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:03Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}},
            {"type":"event_msg","timestamp":"2026-01-01T00:00:04Z","payload":{"type":"token_count","info":"ignored"}}]))
        result=cli.parse_codex(tmp_path/".codex"); assert [m["created_at"].second for m in result.msgs]==[1,3] and result.convs[0]["updated_at"].second==4
        assert [m["id"] for m in result.msgs]==[cli.gen_id("codex",f"{result.convs[0]['id']}:{i}") for i in (1,3)]

    def test_native_binding_survives_transcript_move(self,tmp_path):
        import duckdb
        from ai_convos import cli
        root=tmp_path/".codex"; a,b=root/"sessions/a.jsonl",root/"sessions/b.jsonl"; a.parent.mkdir(parents=True); a.write_text("\n".join(json.dumps(x) for x in [{"type":"session_meta","payload":{"id":"native","cwd":"/repo"}},{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}},{"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}])); first=cli.parse_codex(root,files=[a]); db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,first); b.write_text(a.read_text()); moved=cli.parse_codex(root,files=[b],bindings=cli.session_bindings(db)); assert ([c["id"] for c in moved.convs],[m["id"] for m in moved.msgs])==([c["id"] for c in first.convs],[m["id"] for m in first.msgs]); cli.upsert(db,moved); assert db.execute("SELECT (SELECT COUNT(*) FROM conversations),(SELECT COUNT(*) FROM messages)").fetchone()==(1,2)

    def test_missing_native_id_remains_unbound_capture_identity(self,tmp_path):
        import duckdb
        from ai_convos import cli
        root=tmp_path/".codex"; a,b=root/"sessions/a.jsonl",root/"sessions/renamed.jsonl"; a.parent.mkdir(parents=True); events=[{"type":"session_meta","payload":{"cwd":"/repo"}},{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}}]; a.write_text("\n".join(map(json.dumps,events))); b.write_text(a.read_text()); parsed=cli.parse_codex(root); metadata=[json.loads(c["metadata"]) for c in parsed.convs]; db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,parsed)
        assert len({c["id"] for c in parsed.convs})==2 and all("session_id" not in m for m in metadata) and db.execute("SELECT (SELECT count(*) FROM conversations),(SELECT count(*) FROM messages),(SELECT count(*) FROM provider_sessions)").fetchone()==(2,2,0)

    def test_legacy_filename_and_exact_native_ids_alias_one_conversation(self,tmp_path):
        import duckdb
        from ai_convos import cli
        root=tmp_path/".codex"; path=root/"sessions/rollout-native.jsonl"; path.parent.mkdir(parents=True); path.write_text("\n".join(map(json.dumps,[{"type":"session_meta","payload":{"id":"native"}},{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}}]))); parsed=cli.parse_codex(root,files=[path]); cid=parsed.convs[0]["id"]; db=duckdb.connect(); cli.init_schema(db); db.execute("INSERT INTO provider_sessions VALUES ('codex','rollout-native',?)",[cid]); cli.upsert(db,parsed); assert set(db.execute("SELECT session_id,conversation_id FROM provider_sessions").fetchall())=={("rollout-native",cid),("native",cid)} and db.execute("SELECT COUNT(*) FROM conversations").fetchone()[0]==1

    def test_same_batch_native_session_keeps_one_complete_transcript(self,tmp_path):
        import duckdb
        from ai_convos import cli
        root=tmp_path/".codex"; a,b=root/"sessions/a.jsonl",root/"sessions/b.jsonl"; a.parent.mkdir(parents=True); events=[{"type":"session_meta","timestamp":"2026-01-01T00:00:00Z","payload":{"id":"same","cwd":"/repo"}},{"type":"response_item","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}},{"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}]; a.write_text("\n".join(map(json.dumps,events[:2]))); b.write_text("\n".join(map(json.dumps,events))); parsed=cli.parse_codex(root); assert len(parsed.convs)==2; db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,parsed); assert db.execute("SELECT (SELECT count(*) FROM conversations),(SELECT count(*) FROM messages),(SELECT count(*) FROM provider_sessions)").fetchone()==(1,2,1)

    def test_native_input_accounting_distinguishes_empty_from_failed(self,tmp_path):
        from ai_convos import cli
        root=tmp_path/".codex"; sessions=root/"sessions"; sessions.mkdir(parents=True); (sessions/"empty.jsonl").write_text(""); (sessions/"bad.jsonl").write_bytes(b"\xff")
        parsed=cli.parse_codex(root)
        assert not parsed.convs and parsed.failed_inputs==[str(sessions/"bad.jsonl")]
        combined=cli.ParseResult()+parsed; combined+=cli.ParseResult(failed_inputs=["another.jsonl"])
        assert combined.failed_inputs==[str(sessions/"bad.jsonl"),"another.jsonl"]

    def test_same_batch_divergent_native_session_fails_before_mutation(self,tmp_path):
        import duckdb,pytest
        from ai_convos import cli
        root=tmp_path/".codex"; sessions=root/"sessions"; sessions.mkdir(parents=True); base=lambda text:[{"type":"session_meta","payload":{"id":"same","cwd":"/repo"}},{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":text}]}}]; (sessions/"a.jsonl").write_text("\n".join(map(json.dumps,base("alpha")))); (sessions/"b.jsonl").write_text("\n".join(map(json.dumps,base("beta")))); db=duckdb.connect(); cli.init_schema(db)
        with pytest.raises(ValueError,match="divergent provider session"): cli.upsert(db,cli.parse_codex(root))
        assert db.execute("SELECT (SELECT count(*) FROM conversations),(SELECT count(*) FROM messages),(SELECT count(*) FROM provider_sessions)").fetchone()==(0,0,0)

    def test_duplicate_identity_validation_is_linear_and_compares_complete_fields(self):
        from ai_convos import cli
        accesses=[0]
        class Row(dict):
            def __getitem__(self,key): accesses[0]+=1; return super().__getitem__(key)
        rows=[Row(id=f"m{i}",content="prefix"*100,metadata="{}") for i in range(2000)]
        assert cli._id_conflict([*rows,*rows],("content","metadata")) is None
        assert accesses[0]<=len(rows)*8
        assert cli._id_conflict([*rows,{**rows[-1],"content":"prefix"*100+"different"}],("content","metadata"))=="m1999"
        assert cli._id_conflict([*rows,{**rows[0],"metadata":"{\"changed\":true}"}],("content","metadata"))=="m0"

    def test_chunked_ingest_rejects_divergent_duplicates_before_opening_archive(self,monkeypatch):
        import pytest
        from ai_convos import cli
        conv=dict(id="c",source="codex",title="long",created_at=None,updated_at=None,model=None,cwd=None,git_branch=None,project_id=None,metadata="{}")
        msgs=[dict(id=f"m{i}",conversation_id="c",role="user",content="evidence",thinking=None,created_at=None,model=None,metadata="{}",parent_id=None) for i in range(501)]
        monkeypatch.setattr(cli,"_core",lambda **_:pytest.fail("divergent batch opened archive"))
        with pytest.raises(ValueError,match="divergent provider session in import batch: m0"):
            cli.commit_result(cli.ParseResult(convs=[conv],msgs=[*msgs,{**msgs[0],"content":"different evidence"}]),purpose="test.ingest")

    def test_parse_result_relations_fail_before_any_write(self):
        import duckdb,pytest
        from ai_convos import cli
        message=dict(id="m",conversation_id="missing",role="user",content="x",thinking=None,created_at=None,model=None,metadata="{}",parent_id=None)
        cases=[cli.ParseResult(msgs=[message]),cli.ParseResult(tools=[dict(id="t",message_id="missing")]),cli.ParseResult(attachs=[dict(id="a",message_id="missing")]),cli.ParseResult(artifacts=[dict(id="a",conversation_id="missing")]),cli.ParseResult(edits=[dict(id="e",message_id="missing")]),cli.ParseResult(edit_evidence=[dict(file_edit_id="missing",status="confirmed",reason="x",tool_call_id=None)])]
        for result in cases:
            db=duckdb.connect(); cli.init_schema(db)
            with pytest.raises(ValueError,match="reference unavailable"): cli.upsert(db,result)
            assert db.execute("SELECT (SELECT count(*) FROM conversations),(SELECT count(*) FROM messages),(SELECT count(*) FROM tool_calls),(SELECT count(*) FROM attachments),(SELECT count(*) FROM artifacts),(SELECT count(*) FROM file_edits)").fetchone()==(0,0,0,0,0,0); db.close()

    def test_admission_quarantines_only_exact_main_startup_wrapper_after_parsing(self,tmp_path):
        import duckdb
        from ai_convos import cli
        root=tmp_path/".codex"; sessions=root/"sessions"; sessions.mkdir(parents=True); wrapper="# AGENTS.md instructions for /repo\n\n<INSTRUCTIONS>\nrules\n</INSTRUCTIONS>"; event=lambda sid,text:[{"type":"session_meta","payload":{"id":sid}},{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":text}]}}]; (sessions/"noise.jsonl").write_text("\n".join(map(json.dumps,event("noise",wrapper)))); (sessions/"prompt.jsonl").write_text("\n".join(map(json.dumps,event("prompt",wrapper+"\nactual request")))); parsed=cli.parse_codex(root); db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,parsed); assert db.execute("SELECT (SELECT COUNT(*) FROM conversations),(SELECT COUNT(*) FROM messages),(SELECT COUNT(*) FROM provider_sessions)").fetchone()==(2,2,2); assert db.execute("SELECT json_extract_string(metadata,'$.capture_mode') FROM conversations WHERE json_extract_string(metadata,'$.session_id')='noise'").fetchone()[0]=="startup-stub-candidate" and db.execute("SELECT json_extract_string(metadata,'$.capture_mode') FROM conversations WHERE json_extract_string(metadata,'$.session_id')='prompt'").fetchone()[0]=="transcript"

    def test_upsert_provenance_targets_only_changed_rows(self):
        import duckdb
        from ai_convos import cli
        conv=dict(id="c",source="codex",title="t",created_at=None,updated_at=None,model=None,cwd="/repo",git_branch=None,project_id=None,metadata="{}"); msg=dict(id="m",conversation_id="c",role="assistant",content="done",thinking=None,created_at=None,model=None,metadata="{}",parent_id=None); edit=dict(id="e",message_id="m",file_path="x.py",edit_type="write",content="x",created_at=None,old_content=None); result=cli.ParseResult([conv],[msg],edits=[edit],edit_evidence=[dict(file_edit_id="e",status="confirmed",reason="test_fixture",tool_call_id=None)]); db=duckdb.connect(); cli.init_schema(db)
        cli.upsert(db,result); assert result.provenance_conversations=={"c"} and result.provenance_edits=={"e"}; cli.upsert(db,result); assert not result.provenance_conversations and not result.provenance_edits

    def test_aware_parser_timestamps_compare_equal_to_duckdb_storage(self):
        import duckdb
        from ai_convos import cli
        when=cli.ts_from_iso("2026-01-01T00:00:00Z"); conv=dict(id="c",source="codex",title="t",created_at=when,updated_at=when,model=None,cwd=None,git_branch=None,project_id=None,metadata="{}"); msg=dict(id="m",conversation_id="c",role="user",content="same",thinking=None,created_at=when,model=None,metadata="{}",parent_id=None); db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,cli.ParseResult([conv],[msg])); generation=cli.archive_state(db)[1]
        cli.upsert(db,cli.ParseResult([conv],[msg])); assert cli.archive_state(db)[1]==generation

    def test_upsert_reports_only_new_or_changed_rows(self):
        import duckdb
        from ai_convos import cli
        when=cli.ts_from_iso("2026-01-01T00:00:00Z"); conv=dict(id="c",source="codex",title="t",created_at=when,updated_at=when,model=None,cwd=None,git_branch=None,project_id=None,metadata="{}"); msg=lambda mid,text:dict(id=mid,conversation_id="c",role="user",content=text,thinking=None,created_at=when,model=None,metadata="{}",parent_id=None); tool=lambda output:dict(id="t",message_id="m",tool_name="shell",input="{}",output=output,status="complete",duration_ms=None,created_at=when); edit=dict(id="e",message_id="m",file_path="x.py",edit_type="write",content="x",created_at=when,old_content=None); evidence=dict(file_edit_id="e",status="confirmed",reason="provider_success",tool_call_id="t"); db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,cli.ParseResult([conv],[msg("m","old")],[tool('"old"')],edits=[edit],edit_evidence=[evidence]))
        result=cli.upsert(db,cli.ParseResult([conv],[msg("m","old"),msg("new","new")],[tool('"new"')],edits=[edit],edit_evidence=[evidence])); assert result[:5]==(0,1,1,0,0)

    def test_upsert_reclassifies_historical_edit_without_deleting_raw_row(self):
        import duckdb
        from ai_convos import cli
        db=duckdb.connect(); cli.init_schema(db); db.execute("INSERT INTO conversations(id,source,metadata) VALUES ('c','codex','{}'); INSERT INTO messages(id,conversation_id,role,metadata) VALUES ('m','c','assistant','{}'); INSERT INTO tool_calls(id,message_id,input,output) VALUES ('t','m','{}','{}'); INSERT INTO file_edits VALUES ('e','m','x.py','write','x',NULL,NULL); INSERT INTO provenance.file_edit_evidence VALUES ('e','unverified','source_unavailable',NULL)"); before=cli.archive_state(db)[1]; result=cli.ParseResult(edit_evidence=[dict(file_edit_id="e",status="invalid",reason="provider_failure",tool_call_id="t")]); cli.upsert(db,result)
        assert db.execute("SELECT COUNT(*) FROM file_edits WHERE id='e'").fetchone()[0]==1 and db.execute("SELECT status,reason,tool_call_id FROM provenance.file_edit_evidence WHERE file_edit_id='e'").fetchone()==("invalid","provider_failure","t") and cli.archive_state(db)[1]>before
        generation=cli.archive_state(db)[1]; cli.upsert(db,result); assert cli.archive_state(db)[1]==generation

    def test_upsert_discards_unconfirmed_evidence_without_an_edit_row(self,tmp_path):
        import duckdb
        from ai_convos import cli
        root=tmp_path/".codex/sessions"; root.mkdir(parents=True); (root/"s.jsonl").write_text("\n".join(map(json.dumps,[{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"try"}]}},{"type":"response_item","payload":{"type":"function_call","name":"exec_command","call_id":"missing","arguments":json.dumps({"cmd":"echo x > a.py"})}}]))); result=cli.parse_codex(tmp_path/".codex"); db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,result)
        assert len(result.tools)==1 and result.edits==[] and result.edit_evidence==[] and db.execute("SELECT (SELECT COUNT(*) FROM tool_calls),(SELECT COUNT(*) FROM file_edits),(SELECT COUNT(*) FROM provenance.file_edit_evidence)").fetchone()==(1,0,0)

    def test_input_images_become_bounded_durable_attachments(self,tmp_path,monkeypatch):
        import ai_convos.cli as cli
        raw=b"\x89PNG\r\n\x1a\ncapture"; monkeypatch.setattr(cli,"DATA_DIR",tmp_path/"archive"); monkeypatch.setattr(cli,"ATTACHMENT_LIMIT",len(raw)); sessions=tmp_path/".codex/sessions"; sessions.mkdir(parents=True); session=sessions/"image.jsonl"
        session.write_text(json.dumps({"type":"response_item","timestamp":"2026-01-01T00:00:00Z","payload":{"type":"message","role":"user","content":[{"type":"input_image","image_url":"data:image/png;base64,"+__import__("base64").b64encode(raw).decode()},{"type":"input_image","image_url":"data:image/png;base64,"+__import__("base64").b64encode(raw+b"x").decode()}]}}))
        result=cli.parse_codex(tmp_path/".codex"); assert len(result.msgs)==1 and result.msgs[0]["content"]=="" and len(result.attachs)==2
        saved,large=result.attachs; path=Path(saved["path"]); assert (saved["message_id"],saved["filename"],saved["mime_type"],saved["size"],path.read_bytes())==(result.msgs[0]["id"],"image-1.png","image/png",len(raw),raw)
        assert path.parent==tmp_path/"archive/attachments" and path.stat().st_mode&0o777==0o600 and path.parent.stat().st_mode&0o777==0o700 and large["path"] is None and large["size"]==len(raw)+1 and not saved["url"]
        assert len(cli.hook_result("codex",session).attachs)==2 and len(list(path.parent.iterdir()))==1

    def test_parse_function_calls(self, tmp_path):
        """Parse Codex session with function calls."""
        from ai_convos.cli import parse_codex

        sessions_dir = tmp_path / ".codex" / "sessions"
        sessions_dir.mkdir(parents=True)

        jsonl = sessions_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "session_meta", "timestamp": "2024-01-01T00:00:00Z", "payload": {}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:01Z", "payload": {"type": "function_call", "name": "shell", "arguments": {"command": "ls -la"}}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:02Z", "payload": {"type": "message", "role": "assistant", "content": [{"type": "text", "text": "Done"}]}}),
        ]))

        result = parse_codex(tmp_path / ".codex")

        assert len(result.tools) == 1
        assert result.tools[0]["tool_name"] == "shell"
        assert result.tools[0]["message_id"] in {m["id"] for m in result.msgs}  # leading call anchors forward to the first message

    def test_parse_empty_function_call_arguments(self, tmp_path):
        from ai_convos.cli import parse_codex
        sessions = tmp_path / ".codex" / "sessions"; sessions.mkdir(parents=True)
        (sessions / "session.jsonl").write_text("\n".join([
            json.dumps({"type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "list"}]}}),
            json.dumps({"type": "response_item", "payload": {"type": "function_call", "name": "list_dir", "arguments": "{}"}})]))
        assert parse_codex(tmp_path / ".codex").tools[0]["input"] == "{}"

    def test_function_calls_anchor_to_preceding_message(self, tmp_path):
        """Tools and shell edits attach to the nearest preceding message, never to a phantom id."""
        from ai_convos.cli import parse_codex

        sessions_dir = tmp_path / ".codex" / "sessions"
        sessions_dir.mkdir(parents=True)

        jsonl = sessions_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "session_meta", "timestamp": "2024-01-01T00:00:00Z", "payload": {}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:01Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "fix it"}]}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:02Z", "payload": {"type": "function_call", "name": "shell", "call_id": "c1", "arguments": {"command": "echo x > /out.txt"}}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:03Z", "payload": {"type": "function_call_output", "call_id": "c1", "output": "ok"}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:04Z", "payload": {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "done"}]}}),
        ]))

        result = parse_codex(tmp_path / ".codex")

        user_id = next(m["id"] for m in result.msgs if m["role"] == "user")
        assert len(result.tools) == 1 and result.tools[0]["status"] == "complete" and json.loads(result.tools[0]["output"]) == "ok"
        assert all(t["message_id"] == user_id for t in result.tools)
        assert len(result.edits) == 1  # redirect target is exact; content stays the command (unknown effect)
        assert result.edits[0]["file_path"] == "/out.txt"
        assert result.edits[0]["edit_type"] == "shell"
        assert result.edits[0]["old_content"] is None

    def test_heredoc_write_edits(self, tmp_path):
        """cat > file <<EOF heredocs yield write edits with the exact full content."""
        from ai_convos.cli import parse_codex

        sessions_dir = tmp_path / ".codex" / "sessions"
        sessions_dir.mkdir(parents=True)

        cmd = "cat > src/x.py <<'EOF'\nprint('a')\nprint('b')\nEOF"
        jsonl = sessions_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "session_meta", "timestamp": "2024-01-01T00:00:00Z", "payload": {"cwd": "/repo"}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:01Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "write it"}]}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:02Z", "payload": {"type": "function_call", "name": "exec_command", "call_id":"write", "arguments": json.dumps({"cmd": cmd})}}),
            json.dumps({"type":"response_item","timestamp":"2024-01-01T00:00:03Z","payload":{"type":"function_call_output","call_id":"write","output":"Process exited with code 0"}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:04Z", "payload": {"type": "function_call", "name": "exec_command", "arguments": json.dumps({"cmd": "python3 - <<'PY'\nprint(1)\nPY"})}}),
        ]))

        result = parse_codex(tmp_path / ".codex")

        assert len(result.edits) == 1  # interpreter heredocs (no redirect) are not edits
        assert result.edits[0]["file_path"] == "/repo/src/x.py"
        assert result.edits[0]["edit_type"] == "write"
        assert result.edits[0]["content"] == "print('a')\nprint('b')"

    def test_apply_patch_edits(self, tmp_path):
        """exec_command apply_patch heredocs yield exact per-hunk edits with before/after text."""
        from ai_convos.cli import parse_codex

        sessions_dir = tmp_path / ".codex" / "sessions"
        sessions_dir.mkdir(parents=True)

        patch = ("apply_patch <<'PATCH'\n*** Begin Patch\n"
                 "*** Update File: src/app.py\n@@\n ctx\n-old line\n+new line\n@@\n+pure add\n"
                 "*** Add File: docs/new.md\n+hello\n+world\n*** End of File\n"
                 "*** End Patch\nPATCH")
        jsonl = sessions_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "session_meta", "timestamp": "2024-01-01T00:00:00Z", "payload": {"cwd": "/repo"}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:01Z", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "patch it"}]}}),
            json.dumps({"type": "response_item", "timestamp": "2024-01-01T00:00:02Z", "payload": {"type": "function_call", "name": "exec_command", "call_id":"patch", "arguments": json.dumps({"cmd": patch, "workdir": "/repo"})}}),
            json.dumps({"type":"response_item","timestamp":"2024-01-01T00:00:03Z","payload":{"type":"function_call_output","call_id":"patch","output":"Exit code: 0"}}),
        ]))

        result = parse_codex(tmp_path / ".codex")

        e = result.edits
        assert [(x["file_path"], x["edit_type"]) for x in e] == \
               [("/repo/src/app.py", "edit"), ("/repo/src/app.py", "edit"), ("/repo/docs/new.md", "write")]
        assert e[0]["old_content"] == "ctx\nold line" and e[0]["content"] == "ctx\nnew line"
        assert e[1]["old_content"] is None and e[1]["content"] == "pure add"  # insert-only hunk: no anchor
        assert e[2]["old_content"] is None and e[2]["content"] == "hello\nworld"
        assert all(x["message_id"] == result.msgs[0]["id"] for x in e)

    def test_custom_exec_tools_and_apply_patch_edits(self, tmp_path):
        from ai_convos.cli import parse_codex
        sessions = tmp_path/".codex"/"sessions"; sessions.mkdir(parents=True); patch = "*** Begin Patch\n*** Update File: src/app.py\n@@\n-old\n+new\n*** End Patch"
        code = rf'const unrelated = "\x1b"; const patch = {json.dumps(patch)}; text(await tools.apply_patch(patch));'
        (sessions/"session.jsonl").write_text("\n".join(json.dumps(x) for x in [
            {"type":"session_meta","timestamp":"2026-01-01T00:00:00Z","payload":{"cwd":"/repo"}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"fix"}]}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"custom_tool_call","name":"exec","call_id":"c1","status":"completed","input":code}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:03Z","payload":{"type":"custom_tool_call_output","call_id":"c1","output":[{"type":"input_text","text":"Script completed\nWall time 0.0 seconds\nOutput:\n"},{"type":"input_text","text":"{}"}]}}]))
        result = parse_codex(tmp_path/".codex"); assert len(result.tools) == 1 and result.tools[0]["tool_name"] == "exec" and result.tools[0]["status"] == "complete" and json.loads(result.tools[0]["input"])["code"] == code and "Script completed" in result.tools[0]["output"]
        assert len(result.edits) == 1 and (result.edits[0]["file_path"], result.edits[0]["old_content"], result.edits[0]["content"]) == ("/repo/src/app.py", "old", "new")

    def test_failed_missing_and_timed_out_function_edits_are_not_facts(self,tmp_path):
        from ai_convos.cli import parse_codex
        sessions=tmp_path/".codex/sessions"; sessions.mkdir(parents=True); call=lambda cid,path:{"type":"response_item","payload":{"type":"function_call","name":"exec_command","call_id":cid,"arguments":json.dumps({"cmd":f"echo x > {path}"})}}; output=lambda cid,text:{"type":"response_item","payload":{"type":"function_call_output","call_id":cid,"output":text}}; events=[{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"try"}]}},call("failed","a.py"),output("failed","Process exited with code 2"),call("negative","b.py"),output("negative",'{"exit_code":-1}'),call("rejected","c.py"),output("rejected","Rejected by user"),call("running","d.py"),output("running","Process running with session ID 42"),call("missing","e.py")]; (sessions/"s.jsonl").write_text("\n".join(map(json.dumps,events))); result=parse_codex(tmp_path/".codex")
        assert len(result.tools)==5 and {t["status"] for t in result.tools}=={"failed","complete","pending"} and result.edits==[]
        assert [(v["status"],v["reason"]) for v in result.edit_evidence]==[("invalid","provider_failure")]*3+[("unknown","nonterminal_result"),("unknown","result_missing")]

    def test_direct_custom_apply_patch_captures_raw_patch_without_scanning_its_code(self, tmp_path, capsys):
        from ai_convos.cli import parse_codex
        sessions = tmp_path/".codex"/"sessions"; sessions.mkdir(parents=True); patch = "*** Begin Patch\n*** Update File: src/app.py\n@@\n-old\n+new\n*** Update File: tests/test_app.py\n@@\n-code = r'await tools.apply_patch(\"\\s\")'\n+code = \"safe\"\n*** End Patch"
        (sessions/"session.jsonl").write_text("\n".join(json.dumps(x) for x in [
            {"type":"session_meta","timestamp":"2026-01-01T00:00:00Z","payload":{"cwd":"/repo"}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"fix both"}]}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"custom_tool_call","name":"apply_patch","call_id":"c1","input":patch}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:03Z","payload":{"type":"custom_tool_call_output","call_id":"c1","output":"Exit code: 0\nWall time: 0 seconds\nOutput:\nSuccess. Updated"}}]))
        result = parse_codex(tmp_path/".codex")
        assert [(e["file_path"],e["old_content"],e["content"]) for e in result.edits] == [("/repo/src/app.py","old","new"),("/repo/tests/test_app.py",'code = r\'await tools.apply_patch("\\s")\'','code = "safe"')]
        assert {v["status"] for v in result.edit_evidence}=={"confirmed"} and {v["tool_call_id"] for v in result.edit_evidence}=={result.tools[0]["id"]}
        assert len(result.tools) == 1 and result.tools[0]["tool_name"] == "apply_patch" and not capsys.readouterr().err

    def test_custom_exec_patch_text_is_not_an_edit(self, tmp_path):
        from ai_convos.cli import parse_codex
        sessions = tmp_path/".codex"/"sessions"; sessions.mkdir(parents=True)
        code = 'const sample = "await tools.apply_patch(patch)"; text(sample);'
        (sessions/"session.jsonl").write_text("\n".join(json.dumps(x) for x in [
            {"type":"session_meta","timestamp":"2026-01-01T00:00:00Z","payload":{"cwd":"/repo"}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"inspect"}]}},
            {"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"custom_tool_call","name":"exec","call_id":"c1","input":code}}]))
        result = parse_codex(tmp_path/".codex"); assert len(result.tools) == 1 and result.edits == []

    def test_failed_custom_edits_do_not_create_file_edits_or_parse_noise(self, tmp_path, capsys):
        from ai_convos.cli import parse_codex
        sessions = tmp_path/".codex"/"sessions"; sessions.mkdir(parents=True)
        malformed = r'const patch = "*** Begin Patch\n*** Update File: x.py\n\-old\n+new\n*** End Patch"; await tools.apply_patch(patch);'; patch = "*** Begin Patch\n*** Update File: y.py\n@@\n-old\n+new\n*** End Patch"
        (sessions/"session.jsonl").write_text("\n".join(json.dumps(x) for x in [
            {"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"keep me"}]}},
            {"type":"response_item","payload":{"type":"custom_tool_call","name":"exec","call_id":"c1","input":malformed}},
            {"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c1","output":[{"type":"input_text","text":"Script failed"},{"type":"input_text","text":"apply_patch verification failed"}]}},
            {"type":"response_item","payload":{"type":"custom_tool_call","name":"apply_patch","call_id":"c2","input":patch}},
            {"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c2","output":"Exit code: 2\ninvalid patch input"}}]))
        result = parse_codex(tmp_path/".codex")
        assert [m["content"] for m in result.msgs] == ["keep me"] and len(result.tools) == 2 and {t["status"] for t in result.tools} == {"failed"} and result.edits == []
        assert not capsys.readouterr().err

    def test_preserve_system_messages(self, tmp_path):
        """System and developer evidence is preserved for query-time filtering."""
        from ai_convos.cli import parse_codex

        sessions_dir = tmp_path / ".codex" / "sessions"
        sessions_dir.mkdir(parents=True)

        jsonl = sessions_dir / "session.jsonl"
        jsonl.write_text("\n".join([
            json.dumps({"type": "session_meta", "timestamp": "2024-01-01T00:00:00Z", "payload": {}}),
            json.dumps({"type": "response_item", "payload": {"type": "message", "role": "developer", "content": [{"type": "text", "text": "System prompt"}]}}),
            json.dumps({"type": "response_item", "payload": {"type": "message", "role": "system", "content": [{"type": "text", "text": "Instructions"}]}}),
            json.dumps({"type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Hello"}]}}),
        ]))

        result = parse_codex(tmp_path / ".codex")

        assert [m["role"] for m in result.msgs] == ["developer","system","user"]


# ---- Muse Session Parser Tests ----

def _muse_run(seq, event, sid="sess-1", run="run-1", ts=1789934104303999):
    return {"schema_version":1,"id":f"e{seq}","stream":{"kind":"session","id":sid},"sequence":seq,"recorded_at":ts+seq,"record_type":"event","durability":"durable","causation_id":None,"payload_type":"runtime.session","payload_schema_version":1,"payload":{"kind":"run","run_id":run,"event":event}}

def _muse_rec(seq, payload_type, kind, record, sid="sess-1", ts=1789934104303999):
    return {"schema_version":1,"id":f"e{seq}","stream":{"kind":"session","id":sid},"sequence":seq,"recorded_at":ts+seq,"record_type":"event","durability":"durable","causation_id":None,"payload_type":payload_type,"payload_schema_version":1,"payload":{"kind":kind,"record":record}}

def _muse_session_dir(root, sid="sess-1"):
    d=root/"2026"/"09"/"20"/sid; d.mkdir(parents=True); return d/"session.jsonl"

class TestMuseParser:
    """Tests for parsing Muse session JSONL files."""

    def _basic(self, sid="sess-1"):
        return [
            _muse_rec(1,"runtime.session.route_facts","route_facts",{"cwd":"/repo","pid":1},sid),
            _muse_rec(2,"session.workspace_branch.observed","workspace_branch",{"command_id":sid,"workspace_root":"/repo","reference":{"kind":"branch","name":"main"},"vcs":"git","commit":"abc123"},sid),
            _muse_run(3,{"kind":"started","prompt":"Fix it"},sid),
            _muse_run(4,{"kind":"model_completed","usage":{},"duration_ms":1,"finish_reason":"tool_calls","model":"muse-spark-1.3"},sid),
            _muse_run(5,{"kind":"assistant_tool_calls_committed","message_id":"msg-1","response_id":"resp-1","tool_calls":[{"id":"fc-1","call_id":"call-1","name":"bash","args":json.dumps({"command":"ls","description":"list"})}]},sid),
            _muse_run(6,{"kind":"tool_result_batch_committed","batch_id":"msg-1","results":[{"tool_call_index":0,"tool_call_id":"call-1","text":"out"}]},sid),
            _muse_run(7,{"kind":"reasoning_summary_committed","message_id":"rsm-1","response_id":"resp-1","text":"Thinking out loud"},sid),
            _muse_run(8,{"kind":"assistant_message_committed","message_id":"msg-2","response_id":"resp-2","text":"Done!"},sid),
        ]

    def test_parse_basic_session(self, tmp_path):
        from ai_convos.cli import parse_muse, ts_from_epoch
        _muse_session_dir(tmp_path/"muse").write_text("\n".join(map(json.dumps,self._basic())))
        result=parse_muse(tmp_path/"muse")
        assert len(result.convs)==1 and len(result.msgs)==4 and len(result.tools)==1
        conv=result.convs[0]
        assert (conv["source"],conv["cwd"],conv["git_branch"],conv["model"],conv["title"])==("muse","/repo","main","muse-spark-1.3","Fix it")
        assert json.loads(conv["metadata"])=={"session_id":"sess-1","session_kind":"main","session_kind_evidence":"inferred","capture_mode":"transcript","git_commit":"abc123"}
        assert (conv["created_at"],conv["updated_at"])==(ts_from_epoch(1789934104304000/1e6),ts_from_epoch(1789934104304007/1e6))
        user=[m for m in result.msgs if m["role"]=="user"][0]
        assert user["content"]=="Fix it" and user["thinking"] is None
        batch=[m for m in result.msgs if m["role"]=="assistant" and m["content"]=="" and m["thinking"] is None][0]
        assert batch["model"]=="muse-spark-1.3"
        assert [m for m in result.msgs if m["content"]=="Done!"][0]["thinking"] is None
        assert [m for m in result.msgs if m["thinking"]=="Thinking out loud"][0]["content"]==""
        tool=result.tools[0]
        assert (tool["tool_name"],tool["status"],tool["message_id"])==("bash","complete",batch["id"])
        assert json.loads(tool["input"])["command"]=="ls" and json.loads(tool["output"])=="out"
        assert sorted(json.loads(m["metadata"])["provider_index"] for m in result.msgs)==[2,4,6,7]

    def test_retained_frame_children_are_unpacked(self, tmp_path):
        from ai_convos.cli import parse_muse
        inner=_muse_run(2,{"kind":"started","prompt":"Hi"},sid="sess-9")
        frame={"retained_frame":"session_permission_transaction","frame_schema_version":1,"outer_log_ordinal":1,"transaction_id":"t","children":[{"child_index":0,"record_json":json.dumps(inner)}]}
        _muse_session_dir(tmp_path/"muse",sid="sess-9").write_text(json.dumps(frame))
        result=parse_muse(tmp_path/"muse")
        assert len(result.convs)==1 and result.msgs[0]["content"]=="Hi" and json.loads(result.convs[0]["metadata"])["session_id"]=="sess-9"

    def test_subagent_session_metadata_is_normalized(self, tmp_path):
        from ai_convos.cli import parse_muse
        d=tmp_path/"muse"/"2026"/"09"/"20"/"ab12cd34"/"subagent"/"ef567890"; d.mkdir(parents=True)
        (d/"session.jsonl").write_text(json.dumps(_muse_run(1,{"kind":"started","prompt":"inspect"},sid="ef567890")))
        conv=parse_muse(tmp_path/"muse").convs[0]
        assert json.loads(conv["metadata"])=={"session_id":"ef567890","parent_session_id":"ab12cd34","session_kind":"subagent","session_kind_evidence":"exact","capture_mode":"transcript"}

    def test_impostor_subagent_path_stays_main(self, tmp_path):
        from ai_convos.cli import parse_muse
        d=tmp_path/"archive"/"subagent"/"muse"/"sessions"/"2026"/"09"/"20"/"ab12cd34"; d.mkdir(parents=True)
        (d/"session.jsonl").write_text(json.dumps(_muse_run(1,{"kind":"started","prompt":"inspect"},sid="ab12cd34")))
        conv=parse_muse(tmp_path/"archive").convs[0]
        assert json.loads(conv["metadata"])=={"session_id":"ab12cd34","session_kind":"main","session_kind_evidence":"inferred","capture_mode":"transcript"}

    def test_missing_stream_id_keeps_capture_identity(self, tmp_path):
        from ai_convos.cli import parse_muse_session
        p=_muse_session_dir(tmp_path/"muse",sid="copied"); p.write_text(json.dumps({"sequence":1,"recorded_at":1789934104303999,"payload":{"kind":"run","run_id":"run-1","event":{"kind":"started","prompt":"Hi"}}}))
        assert json.loads(parse_muse_session(p)["conv"]["metadata"])=={"session_kind":"main","session_kind_evidence":"inferred","capture_mode":"transcript"}

    def test_summary_identity_survives_transcript_growth(self, tmp_path):
        from ai_convos.cli import parse_muse_session
        base=[_muse_run(1,{"kind":"started","prompt":"go"},sid="sess-g"),_muse_run(2,{"kind":"reasoning_summary_committed","message_id":"rsm-9","response_id":"resp-9","text":"Thinking"},sid="sess-g")]
        full=base+[_muse_run(3,{"kind":"assistant_message_committed","message_id":"msg-9","response_id":"resp-9","text":"Done"},sid="sess-g")]
        p=_muse_session_dir(tmp_path/"muse",sid="sess-g")
        p.write_text("\n".join(map(json.dumps,base))); early=parse_muse_session(p)
        p.write_text("\n".join(map(json.dumps,full))); late=parse_muse_session(p)
        early_ids={m["id"] for m in early["msgs"]}; late_ids={m["id"] for m in late["msgs"]}
        assert early_ids <= late_ids and len(late["msgs"])==3
        assert [m for m in late["msgs"] if m["thinking"]=="Thinking"][0]["id"] in early_ids

    def test_malformed_json_fails_the_file(self, tmp_path):
        from ai_convos.cli import parse_muse
        p=_muse_session_dir(tmp_path/"muse"); p.write_text(json.dumps(_muse_run(1,{"kind":"started","prompt":"go"}))+"\n{broken")
        result=parse_muse(tmp_path/"muse")
        assert not result.convs and result.failed_inputs==[str(p)]

    def test_terminal_failure_marks_tool_failed_and_missing_result_pending(self, tmp_path):
        from ai_convos.cli import parse_muse
        events=[_muse_run(1,{"kind":"started","prompt":"go"},sid="sess-f"),
            _muse_run(2,{"kind":"assistant_tool_calls_committed","message_id":"m1","response_id":"r1","tool_calls":[{"id":"fc-9","call_id":"call-9","name":"bash","args":"{}"}]},sid="sess-f"),
            _muse_run(3,{"kind":"assistant_tool_calls_committed","message_id":"m2","response_id":"r2","tool_calls":[{"id":"fc-8","call_id":"call-8","name":"bash","args":"{}"}]},sid="sess-f"),
            {"schema_version":1,"id":"e4","stream":{"kind":"session","id":"sess-f"},"sequence":4,"recorded_at":1789934104304003,"record_type":"event","durability":"durable","causation_id":None,"payload_type":"tool_batch.effect.terminal","payload_schema_version":1,"payload":{"kind":"tool_batch_effect","run_id":"run-1","record":{"kind":"terminal","effect_id":"t1","task_id":"t1","task_stream":{"kind":"task","id":"t1"},"call_id":"call-9","outcome":{"kind":"completed","task_completion":{"kind":"terminal","terminal":{"kind":"failed","reason":"boom"}}}}}}]
        _muse_session_dir(tmp_path/"muse",sid="sess-f").write_text("\n".join(map(json.dumps,events)))
        assert sorted(t["status"] for t in parse_muse(tmp_path/"muse").tools)==["failed","pending"]

    def test_empty_session_creates_no_conversation_and_is_not_failed(self, tmp_path):
        from ai_convos.cli import parse_muse
        _muse_session_dir(tmp_path/"muse").write_text("")
        result=parse_muse(tmp_path/"muse")
        assert not result.convs and result.failed_inputs==[]

    def test_native_binding_survives_transcript_move(self, tmp_path):
        import duckdb
        from ai_convos import cli
        root=tmp_path/"muse"; a=_muse_session_dir(root); a.write_text("\n".join(map(json.dumps,self._basic())))
        b=a.parent/"moved.jsonl"
        first=cli.parse_muse(root,files=[a]); db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,first)
        b.write_text(a.read_text())
        moved=cli.parse_muse(root,files=[b],bindings=cli.session_bindings(db))
        assert ([c["id"] for c in moved.convs],[m["id"] for m in moved.msgs])==([c["id"] for c in first.convs],[m["id"] for m in first.msgs])
        cli.upsert(db,moved)
        assert db.execute("SELECT (SELECT COUNT(*) FROM conversations),(SELECT COUNT(*) FROM messages),(SELECT COUNT(*) FROM tool_calls),(SELECT COUNT(*) FROM provider_sessions)").fetchone()==(1,4,1,1)

    def test_file_edits_extract_from_write_and_edit_calls(self, tmp_path):
        import duckdb
        from ai_convos import cli
        def call(mid, resp, cid, name, args):
            return _muse_run(10+len(cid),{"kind":"assistant_tool_calls_committed","message_id":mid,"response_id":resp,"tool_calls":[{"id":f"fc-{cid}","call_id":cid,"name":name,"args":json.dumps(args)}]})
        def res(mid, cid, text):
            return _muse_run(20+len(cid),{"kind":"tool_result_batch_committed","batch_id":mid,"results":[{"tool_call_index":0,"tool_call_id":cid,"text":text}]})
        def fail_for(cid, seq):
            return {"schema_version":1,"id":f"e{seq}","stream":{"kind":"session","id":"sess-e"},"sequence":seq,"recorded_at":1789934104304000+seq,"record_type":"event","durability":"durable","causation_id":None,"payload_type":"tool_batch.effect.terminal","payload_schema_version":1,"payload":{"kind":"tool_batch_effect","run_id":"run-1","record":{"kind":"terminal","effect_id":"t","task_id":"t","task_stream":{"kind":"task","id":"t"},"call_id":cid,"outcome":{"kind":"completed","task_completion":{"kind":"terminal","terminal":{"kind":"failed","reason":"denied"}}}}}}
        events=[_muse_run(1,{"kind":"started","prompt":"edit things"},sid="sess-e"),
            call("m1","r1","call-w1","write_file",{"path":"/repo/new.py","content":"print(1)"}),res("m1","call-w1","wrote 9 bytes to /repo/new.py"),
            call("m2","r2","call-e1","edit_file",{"path":"/repo/old.py","find":"a = 1","replace":"a = 2"}),res("m2","call-e1","edited"),
            call("m3","r3","call-e2","edit_file",{"path":"/repo/old.py","find":"b = 1","replace":"b = 2"}),fail_for("call-e2",30),
            call("m4","r4","call-wf","write_file",{"path":"/repo/no.py","content":"x"}),res("m4","call-wf","denied"),fail_for("call-wf",31),
            call("m5","r5","call-u1","edit_file",{"path":"/repo/maybe.py","find":"c = 1","replace":"c = 2"}),
            call("m6","r6","call-u2","write_file",{"path":"/repo/nope.py","content":"y"}),res("m6","call-u2","permission denied")]
        _muse_session_dir(tmp_path/"muse",sid="sess-e").write_text("\n".join(map(json.dumps,events)))
        result=cli.parse_muse(tmp_path/"muse")
        assert [(e["file_path"],e["edit_type"],e["content"],e["old_content"]) for e in result.edits]==[("/repo/new.py","write","print(1)",None),("/repo/old.py","edit","a = 2","a = 1")]
        assert sorted(v["status"] for v in result.edit_evidence)==["confirmed","confirmed","invalid","invalid","unknown","unknown"]
        assert {v["reason"] for v in result.edit_evidence if v["status"]=="unknown"}=={"result_missing","unconfirmed_result"}
        assert {v["tool_call_id"] for v in result.edit_evidence}=={t["id"] for t in result.tools if t["tool_name"] in ("write_file","edit_file")}
        db=duckdb.connect(); cli.init_schema(db); cli.upsert(db,result)
        assert db.execute("SELECT (SELECT COUNT(*) FROM file_edits),(SELECT COUNT(*) FROM provenance.file_edit_evidence WHERE status='confirmed')").fetchone()==(2,2)

    def test_detect_source_and_parse_source(self, tmp_path):
        from ai_convos import cli
        d=tmp_path/"sessdir"; d.mkdir(); (d/"session.jsonl").write_text(json.dumps(_muse_run(1,{"kind":"started","prompt":"Hi"})))
        assert cli.detect_source(d)=="muse"
        assert len(cli.parse_source(d).convs)==1


def _ag_session_path(app_dir, sid="11111111-2222-3333-4444-555555555555", name="transcript_full.jsonl"):
    p = app_dir / "brain" / sid / ".system_generated" / "logs" / name
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def _ag_summary_db(app_dir, rows):
    import sqlite3
    db = sqlite3.connect(str(app_dir / "conversation_summaries.db"))
    db.execute("CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, workspace_uris TEXT, project_id TEXT, agent_name TEXT, parent_conversation_id TEXT, nesting_depth INTEGER, app_data_dir TEXT)")
    db.executemany("INSERT INTO conversation_summaries VALUES (?,?,?,?,?,?,?,?)", rows)
    db.commit()
    db.close()


class TestAntigravityParser:
    """High-value contract tests for Antigravity transcripts, metadata, and edit evidence."""

    def _basic(self):
        return [
            {"step_index": 0, "type": "USER_INPUT", "status": "DONE", "created_at": "2026-11-27T10:00:00Z", "content": "Fix the bug"},
            {"step_index": 1, "type": "PLANNER_RESPONSE", "status": "RUNNING", "created_at": "2026-11-27T10:00:01Z", "content": "partial"},
            {"step_index": 1, "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": "2026-11-27T10:00:01Z", "content": "Checking file", "thinking": "Inspect first", "model": "gemini-4-neon-xhigh", "tool_calls": [{"id": "c1", "name": "read_file", "args": {"Path": "/repo/a.py"}}]},
            {"step_index": 2, "type": "GENERIC", "source": "MODEL", "status": "DONE", "created_at": "2026-11-27T10:00:02Z", "content": "print(1)"},
            {"step_index": 3, "type": "SYSTEM_MESSAGE", "status": "DONE", "created_at": "2026-11-27T10:00:03Z", "content": "Reminder"},
            {"step_index": 4, "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": "2026-11-27T10:00:04Z", "content": "All done", "model": "gemini-4-neon-xhigh"},
        ]

    def test_metadata_subagent_and_compact_unquoting(self, tmp_path):
        from ai_convos.cli import parse_antigravity, parse_antigravity_session
        parent, child = "aaaaaaaa-1111-2222-3333-444444444444", "bbbbbbbb-1111-2222-3333-444444444444"
        app = tmp_path / "antigravity-cli"
        _ag_session_path(app, parent).write_text("\n".join(map(json.dumps, self._basic())))
        _ag_session_path(app, child).write_text(json.dumps({"step_index": 0, "type": "USER_INPUT", "status": "DONE", "created_at": "2026-11-27T10:00:00Z", "content": "Subtask"}))
        _ag_summary_db(app, [
            (parent, "Bug Fix Session", json.dumps(["file:///repo/my%20app"]), "proj-1", None, "", 0, "antigravity-cli"),
            (child, "Researcher", "[]", None, "research", parent, 1, "antigravity-cli"),
        ])
        result = parse_antigravity(app / "brain")
        by_sid = {json.loads(c["metadata"])["session_id"]: c for c in result.convs}
        main, sub = by_sid[parent], by_sid[child]
        assert (main["source"], main["title"], main["cwd"], main["project_id"], main["model"]) == ("antigravity", "Bug Fix Session", "/repo/my app", "proj-1", "gemini-4-neon-xhigh")
        assert json.loads(sub["metadata"]) == {"session_id": child, "parent_session_id": parent, "session_kind": "subagent", "session_kind_evidence": "exact", "capture_mode": "transcript", "timestamp_basis": "utc", "agent_name": "research", "agent_depth": 1, "originator": "antigravity-cli"}
        assert len(result.tools) == 1 and (result.tools[0]["tool_name"], result.tools[0]["status"]) == ("read_file", "complete")
        # Compact transcript.jsonl double-encoded args + JSON/annotation metadata fallback
        app2 = tmp_path / "fallback"
        compact = _ag_session_path(app2, parent, name="transcript.jsonl")
        compact.write_text("\n".join(map(json.dumps, [
            {"step_index": 0, "type": "USER_INPUT", "status": "DONE", "created_at": "2026-11-27T10:00:00Z", "content": "Hi"},
            {"step_index": 1, "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": "2026-11-27T10:00:01Z", "content": "done", "model": "gemini-4-neon-xhigh", "tool_calls": [{"id": "c1", "name": "write_file", "args": {"Path": json.dumps("/repo/x.py"), "Content": json.dumps("x = 1")}}]},
            {"step_index": 2, "type": "GENERIC", "source": "MODEL", "status": "DONE", "created_at": "2026-11-27T10:00:02Z", "content": "Created file."},
        ])))
        (app2 / "cache").mkdir(parents=True)
        (app2 / "cache" / "conversation_metadata.json").write_text(json.dumps({"conversations": {parent: {"summary": {"WorkspaceURIs": ["file:///workspace/demo"]}}}}))
        (app2 / "annotations").mkdir(parents=True)
        (app2 / "annotations" / f"{parent}.pbtxt").write_text('title: "Annotated Title"\n')
        parsed = parse_antigravity_session(compact)
        assert (parsed["conv"]["title"], parsed["conv"]["cwd"]) == ("Annotated Title", "/workspace/demo")
        assert [(e["file_path"], e["edit_type"], e["content"]) for e in parsed["edits"]] == [("/repo/x.py", "write", "x = 1")]

    def test_file_edit_evidence_and_statuses(self, tmp_path):
        import duckdb
        from ai_convos import cli
        app = tmp_path / "app"
        events = [
            {"step_index": 0, "type": "USER_INPUT", "status": "DONE", "created_at": "2026-11-27T10:00:00Z", "content": "edit files"},
            {"step_index": 1, "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": "2026-11-27T10:00:01Z", "content": "", "model": "gemini-4-neon-xhigh", "tool_calls": [
                {"id": "c1", "name": "write_file", "args": {"Path": "/repo/new.py", "Content": "a=1"}},
                {"id": "c2", "name": "edit_file", "args": {"Path": "/repo/old.py", "Target": "a=1", "Replacement": "a=2"}},
                {"id": "c3", "name": "replace_file_content", "args": {"TargetFile": "/repo/r.py", "TargetContent": "old", "ReplacementContent": "new"}},
                {"id": "c4", "name": "write_to_file", "args": {"TargetFile": "/repo/fail.py", "CodeContent": "nope"}},
                {"id": "c5", "name": "edit_file", "args": {"Path": "/repo/unconfirmed.py", "Target": "x", "Replacement": "y"}},
                {"id": "c6", "name": "write_file", "args": {"Path": "/repo/missing.py", "Content": "z"}},
            ]},
            {"step_index": 2, "type": "GENERIC", "source": "MODEL", "status": "DONE", "created_at": "2026-11-27T10:00:02Z", "content": "Created file."},
            {"step_index": 3, "type": "GENERIC", "source": "MODEL", "status": "DONE", "created_at": "2026-11-27T10:00:03Z", "content": "Made 1 replacement in /repo/old.py"},
            {"step_index": 4, "type": "GENERIC", "source": "MODEL", "status": "DONE", "created_at": "2026-11-27T10:00:04Z", "content": "Updated /repo/r.py"},
            {"step_index": 5, "type": "GENERIC", "source": "MODEL", "status": "ERROR", "created_at": "2026-11-27T10:00:05Z", "error": "permission denied"},
            {"step_index": 6, "type": "GENERIC", "source": "MODEL", "status": "DONE", "created_at": "2026-11-27T10:00:06Z", "content": "nothing matched"},
        ]
        _ag_session_path(app).write_text("\n".join(map(json.dumps, events)))
        result = cli.parse_antigravity(app / "brain")
        assert [t["status"] for t in result.tools] == ["complete", "complete", "complete", "failed", "complete", "pending"]
        assert [(e["file_path"], e["edit_type"], e["content"], e["old_content"]) for e in result.edits] == [
            ("/repo/new.py", "write", "a=1", None),
            ("/repo/old.py", "edit", "a=2", "a=1"),
            ("/repo/r.py", "edit", "new", "old"),
        ]
        assert sorted(v["status"] for v in result.edit_evidence) == ["confirmed", "confirmed", "confirmed", "invalid", "unknown", "unknown"]
        assert {v["reason"] for v in result.edit_evidence if v["status"] == "unknown"} == {"result_missing", "unconfirmed_result"}
        db = duckdb.connect(); cli.init_schema(db); cli.upsert(db, result)
        assert db.execute("SELECT (SELECT COUNT(*) FROM file_edits),(SELECT COUNT(*) FROM provenance.file_edit_evidence WHERE status='confirmed')").fetchone() == (3, 3)

    def test_native_binding_survives_move_and_malformed_fails(self, tmp_path):
        import duckdb
        from ai_convos import cli
        sid = "11111111-2222-3333-4444-555555555555"
        app1, app2 = tmp_path / "a1", tmp_path / "a2"
        a = _ag_session_path(app1, sid); a.write_text("\n".join(map(json.dumps, self._basic())))
        b = _ag_session_path(app2, sid); b.write_text(a.read_text())
        bad = _ag_session_path(app1, "22222222-2222-2222-2222-222222222222"); bad.write_text('{"step_index":0}\n{broken')
        first = cli.parse_antigravity(app1 / "brain")
        assert first.failed_inputs == [str(bad)] and len(first.convs) == 1
        db = duckdb.connect(); cli.init_schema(db); cli.upsert(db, first)
        moved = cli.parse_antigravity(app2 / "brain", files=[b], bindings=cli.session_bindings(db))
        assert ([c["id"] for c in moved.convs], [m["id"] for m in moved.msgs]) == ([c["id"] for c in first.convs], [m["id"] for m in first.msgs])
        cli.upsert(db, moved)
        assert db.execute("SELECT (SELECT COUNT(*) FROM conversations),(SELECT COUNT(*) FROM messages),(SELECT COUNT(*) FROM provider_sessions)").fetchone() == (1, 4, 1)


# ---- ChatGPT Export Parser Tests ----

class TestChatGPTExportParser:
    """Tests for parsing ChatGPT export files."""

    def test_parse_json_export(self, tmp_path):
        """Parse ChatGPT JSON export."""
        from ai_convos.cli import parse_chatgpt

        export = tmp_path / "conversations.json"
        export.write_text(json.dumps([{
            "id": "conv-123",
            "title": "Test Chat",
            "create_time": 1704067200,
            "update_time": 1704067200,
            "mapping": {
                "node1": {"message": {"author": {"role": "user"}, "content": {"parts": ["Hello"]}, "create_time": 1704067200}},
                "node2": {"message": {"author": {"role": "assistant"}, "content": {"parts": ["Hi!"]}, "create_time": 1704067201}},
            }
        }]))

        result = parse_chatgpt(export)

        assert len(result.convs) == 1
        assert result.convs[0]["title"] == "Test Chat"
        assert len(result.msgs) == 2

    def test_parse_zip_export(self, tmp_path):
        """Parse ChatGPT ZIP export."""
        from ai_convos.cli import parse_chatgpt

        export_data = json.dumps([{
            "id": "conv-456",
            "title": "Zipped Chat",
            "mapping": {
                "n1": {"message": {"author": {"role": "user"}, "content": {"parts": ["Test"]}}}
            }
        }])

        zip_path = tmp_path / "export.zip"
        with zipfile.ZipFile(zip_path, 'w') as zf:
            zf.writestr("conversations.json", export_data)

        result = parse_chatgpt(zip_path)

        assert len(result.convs) == 1
        assert result.convs[0]["title"] == "Zipped Chat"

    def test_parse_with_attachments(self, tmp_path):
        """Parse ChatGPT export with image attachments."""
        from ai_convos.cli import parse_chatgpt

        export = tmp_path / "conversations.json"
        export.write_text(json.dumps([{
            "id": "conv-789",
            "mapping": {
                "n1": {"message": {
                    "author": {"role": "user"},
                    "content": {"parts": [
                        {"content_type": "image_asset_pointer", "asset_pointer": "file://image.png", "name": "screenshot.png"}
                    ]}
                }}
            }
        }]))

        result = parse_chatgpt(export)

        assert len(result.attachs) == 1
        assert result.attachs[0]["filename"] == "screenshot.png"

    def test_parse_with_gizmo(self, tmp_path):
        """Parse ChatGPT export with custom GPT (gizmo)."""
        from ai_convos.cli import parse_chatgpt

        export = tmp_path / "conversations.json"
        export.write_text(json.dumps([{
            "id": "conv-gizmo",
            "gizmo_id": "g-abc123",
            "mapping": {}
        }]))

        result = parse_chatgpt(export)

        assert result.convs[0]["project_id"] == "g-abc123"

    def test_tool_only_node_kept_and_threaded(self, tmp_path):
        """Tool-role nodes without text parts still produce a message row (tool_calls reference it);
        parent_id walks the mapping tree past message-less roots."""
        from ai_convos.cli import parse_chatgpt

        export = tmp_path / "conversations.json"
        export.write_text(json.dumps([{
            "id": "conv-tool",
            "mapping": {
                "root": {"message": None, "parent": None},
                "n1": {"message": {"author": {"role": "user"}, "content": {"parts": ["search the web"]}}, "parent": "root"},
                "n2": {"message": {"author": {"role": "tool"}, "content": {"content_type": "execution_output", "text": "raw output"}}, "parent": "n1"},
                "n3": {"message": {"author": {"role": "assistant"}, "content": {"parts": ["Found it."]}}, "parent": "n2"},
            }
        }]))

        result = parse_chatgpt(export)
        by_id = {m["id"]: m for m in result.msgs}
        assert len(result.msgs) == 3  # tool node kept despite empty text
        assert len(result.tools) == 1
        assert result.tools[0]["message_id"] in by_id  # no orphan
        tool_msg = by_id[result.tools[0]["message_id"]]
        assert tool_msg["role"] == "tool" and tool_msg["content"] == "raw output"
        user_msg = next(m for m in result.msgs if m["content"] == "search the web")
        assert user_msg["parent_id"] is None  # walks past the message-less root
        assert tool_msg["parent_id"] == user_msg["id"]
        assert next(m for m in result.msgs if m["content"] == "Found it.")["parent_id"] == tool_msg["id"]

    def test_tree_order_is_explicit_when_timestamps_tie(self,tmp_path):
        from ai_convos.cli import parse_chatgpt
        export=tmp_path/"conversations.json"; same=100; export.write_text(json.dumps([{"id":"ordered","mapping":{"root":{"message":None,"parent":None,"children":["user"]},"final":{"message":{"author":{"role":"assistant"},"content":{"parts":["verdict"]},"create_time":same},"parent":"tool","children":[]},"tool":{"message":{"author":{"role":"tool"},"content":{},"create_time":same},"parent":"user","children":["final"]},"user":{"message":{"author":{"role":"user"},"content":{"parts":["question"]},"create_time":same},"parent":"root","children":["tool"]}}}]))
        result=parse_chatgpt(export); assert [(m["role"],json.loads(m["metadata"])["provider_index"]) for m in result.msgs]==[("user",1),("tool",2),("assistant",3)] and result.msgs[-1]["content"]=="verdict"

    def test_iso_timestamps(self, tmp_path):
        """create_time as ISO string (web list api format) parses instead of becoming NULL."""
        from ai_convos.cli import parse_chatgpt, ts_any

        export = tmp_path / "conversations.json"
        export.write_text(json.dumps([{
            "id": "conv-iso", "create_time": "2024-03-01T12:00:00.000000+00:00", "update_time": 1709294400,
            "mapping": {"n1": {"message": {"author": {"role": "user"}, "content": {"parts": ["hi"]}, "create_time": 1709294400}}}
        }]))

        conv = parse_chatgpt(export).convs[0]
        assert conv["created_at"] is not None and conv["created_at"].year == 2024
        assert conv["updated_at"] is not None  # epoch still works
        assert ts_any(None) is None and ts_any("") is None


# ---- Claude Export Parser Tests ----

class TestClaudeExportParser:
    """Tests for parsing Claude.ai export files."""

    def test_parse_basic_export(self, tmp_path):
        """Parse Claude JSON export."""
        from ai_convos.cli import parse_claude

        export = tmp_path / "conversations.json"
        export.write_text(json.dumps([{
            "uuid": "conv-123",
            "name": "Test Chat",
            "created_at": "2024-01-01T00:00:00Z",
            "chat_messages": [
                {"uuid": "msg-1", "sender": "human", "text": "Hello"},
                {"uuid": "msg-2", "sender": "assistant", "model":"claude-opus-4-8", "text": "Hi there!"},
            ]
        }]))

        result = parse_claude(export)

        assert len(result.convs) == 1
        assert result.convs[0]["title"] == "Test Chat"
        assert len(result.msgs) == 2
        assert [m["role"] for m in result.msgs] == ["user","assistant"]
        assert result.msgs[1]["model"] == "claude-opus-4-8"
        assert json.loads(result.convs[0]["metadata"]) == {"session_id":"conv-123","session_kind":"main","session_kind_evidence":"exact","capture_mode":"export"}

    def test_parse_with_attachments(self, tmp_path):
        """Parse Claude export with attachments."""
        from ai_convos.cli import parse_claude

        export = tmp_path / "conversations.json"
        export.write_text(json.dumps([{
            "uuid": "conv-456",
            "chat_messages": [
                {
                    "uuid": "msg-1",
                    "sender": "human",
                    "text": "Here's a file",
                    "attachments": [
                        {"file_name": "doc.pdf", "file_type": "application/pdf", "file_size": 1024}
                    ]
                }
            ]
        }]))

        result = parse_claude(export)

        assert len(result.attachs) == 1
        assert result.attachs[0]["filename"] == "doc.pdf"

    def test_attachment_and_tool_only_turns_keep_parent_messages(self,tmp_path):
        from ai_convos.cli import parse_claude
        export=tmp_path/"claude.json"; export.write_text(json.dumps([{"uuid":"c","chat_messages":[{"uuid":"a","sender":"human","content":[],"attachments":[{"file_name":"x.pdf","file_type":"application/pdf"}]},{"uuid":"t","sender":"assistant","content":[{"type":"tool_use","id":"call","name":"lookup","input":{"q":"x"}}]},{"uuid":"r","sender":"human","content":[{"type":"tool_result","tool_use_id":"call","content":"found"}]}]}])); result=parse_claude(export); mids={m["id"] for m in result.msgs}
        assert len(result.msgs)==3 and len(result.attachs)==len(result.tools)==1 and result.attachs[0]["message_id"] in mids and result.tools[0]["message_id"] in mids and result.tools[0]["status"]=="complete" and json.loads(result.tools[0]["output"])=="found"

    def test_parse_content_blocks(self, tmp_path):
        """Parse Claude export with content blocks format."""
        from ai_convos.cli import parse_claude

        export = tmp_path / "conversations.json"
        export.write_text(json.dumps([{
            "uuid": "conv-789",
            "chat_messages": [
                {
                    "uuid": "msg-1",
                    "sender": "assistant",
                    "content": [
                        {"type": "text", "text": "Part 1"},
                        {"type": "text", "text": "Part 2"},
                    ]
                }
            ]
        }]))

        result = parse_claude(export)

        # Content blocks should be joined
        assert "Part 1" in result.msgs[0]["content"]


# ---- ID Generation Tests ----

class TestIDGeneration:
    """Tests for consistent ID generation."""

    def test_id_length(self):
        """Generated IDs are 16 characters."""
        from ai_convos.cli import gen_id
        assert len(gen_id("test", "123")) == 16

    def test_id_hex(self):
        """Generated IDs are valid hex."""
        from ai_convos.cli import gen_id
        id_ = gen_id("test", "123")
        int(id_, 16)  # should not raise

    def test_id_consistent_across_syncs(self):
        """Same file path produces same conversation ID."""
        from ai_convos.cli import gen_id

        # Simulating multiple syncs of same session
        path = "/Users/test/.claude/projects/-test/session-abc.jsonl"
        id1 = gen_id("claude-code", path)
        id2 = gen_id("claude-code", path)
        assert id1 == id2


def test_parse_failures_are_visible(capsys):
    from ai_convos.cli import safe_parse
    assert safe_parse("broken fixture", lambda: 1/0) is None
    assert "parse error (broken fixture): ZeroDivisionError" in capsys.readouterr().err


def test_latest_mtime_includes_export_formats(tmp_path):
    from ai_convos.cli import latest_mtime
    (tmp_path / "export.json").write_text("[]"); (tmp_path/"gone.json").symlink_to(tmp_path/"missing.json")
    assert latest_mtime(tmp_path) == (tmp_path / "export.json").stat().st_mtime


# ---- Timestamp Parsing Tests ----

class TestTimestampParsing:
    """Tests for timestamp parsing utilities."""

    @pytest.mark.parametrize('zone',['UTC','Europe/Berlin','America/Los_Angeles','Asia/Kathmandu'])
    def test_absolute_provider_times_are_identical_across_device_timezones(self,monkeypatch,zone):
        import time
        from ai_convos.cli import ts_from_epoch,ts_from_iso
        try:
            with monkeypatch.context() as patch:
                patch.setenv('TZ',zone)
                time.tzset()
                assert ts_from_epoch(1704110400)==ts_from_iso('2024-01-01T12:00:00Z')==ts_from_iso('2024-01-01T17:45:00+05:45')==datetime(2024,1,1,12)
                assert ts_from_iso('2024-01-01T12:00:00')==datetime(2024,1,1,12)
        finally: time.tzset()

    def test_epoch_to_datetime(self):
        """Parse Unix epoch timestamp."""
        from ai_convos.cli import ts_from_epoch
        dt = ts_from_epoch(1704067200)  # 2024-01-01 00:00:00 UTC
        assert dt.year == 2024
        assert dt.month == 1
        assert dt.day == 1

    def test_epoch_none(self):
        """None epoch returns None."""
        from ai_convos.cli import ts_from_epoch
        assert ts_from_epoch(None) is None

    def test_iso_to_datetime(self):
        """Parse ISO format timestamp."""
        from ai_convos.cli import ts_from_epoch, ts_from_iso
        dt = ts_from_iso("2024-01-01T12:00:00Z")
        assert dt == ts_from_epoch(1704110400) and dt.tzinfo is None

    def test_iso_none(self):
        """None ISO returns None."""
        from ai_convos.cli import ts_from_iso
        assert ts_from_iso(None) is None


class TestInstallSkills:
    def test_writes_bundled_skill_to_both_targets(self, tmp_path, monkeypatch):
        """install_skills resolves the bundled SKILL.md and installs it to codex + claude + antigravity dirs."""
        from ai_convos.cli import install_skills
        src = Path(__file__).resolve().parents[1] / "skills" / "convos" / "SKILL.md"
        assert src.exists(), "bundled skill missing from repo source tree"
        monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))
        monkeypatch.setenv("CODEX_HOME", str(tmp_path / ".codex"))
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "custom-claude"))
        monkeypatch.setenv("ANTIGRAVITY_CONFIG_DIR", str(tmp_path / "custom-ag"))
        install_skills()
        dests = [tmp_path / ".codex" / "skills" / "convos" / "SKILL.md",
                 tmp_path / "custom-claude" / "skills" / "convos" / "SKILL.md",
                 tmp_path / "custom-ag" / "skills" / "convos" / "SKILL.md"]
        assert all(d.read_text() == src.read_text() for d in dests)


def test_resumed_codex_transcript_with_renumbered_lines_adds_only_its_new_messages(tmp_path):
    """Codex rewrites an old transcript with other line numbers before it appends to it; archived rows must neither repeat nor take another message's text."""
    import duckdb; from ai_convos import cli
    path, noise = tmp_path/"s.jsonl", {"type":"event_msg","payload":{}}
    said = lambda s,role,text,**extra: {"timestamp":f"2026-01-01T00:00:{s:02d}Z","type":"response_item","payload":{"type":"message","role":role,"content":[{"type":"input_text","text":text}],**extra}}
    image = {"type":"input_image","image_url":"data:image/png;base64,YWJj"}
    meta, tool = {"timestamp":"2026-01-01T00:00:00Z","type":"session_meta","payload":{"id":"s"}}, {"timestamp":"2026-01-01T00:00:03Z","type":"response_item","payload":{"type":"function_call","name":"old","arguments":"{}"}}
    old = [said(1,"user","go"),said(2,"assistant","first"),tool,said(4,"user","continue"),said(5,"assistant","second")]; old[0]["payload"]["content"].append(image)
    new = [said(6,"user","continue"),said(7,"user","go on",id="u1"),said(8,"assistant","third",id="a1")]; new[1]["payload"]["content"].append(image)
    def ingest(db, events):
        path.write_text("\n".join(map(json.dumps,events))); s = cli.parse_codex_session(path,cli.session_bindings(db)); r = cli.ParseResult(convs=[s["conv"]],msgs=s["msgs"],tools=s["tools"],attachs=s["attachs"]); cli.prepare_result(r); cli.upsert(db,r)
        return [db.execute(q).fetchall() for q in ("SELECT id,content,metadata FROM messages ORDER BY CAST(metadata->>'provider_index' AS INT)","SELECT id,message_id FROM tool_calls","SELECT id,message_id FROM attachments ORDER BY id")]
    for name, renumbered in (("shorter",[meta,*old]),("longer",[meta,*[noise]*9,*old]),("copied prefix dropped",[meta,*old[2:]]),("copied prefix with the repeated text dropped",[meta,old[4]])):
        with duckdb.connect(str(tmp_path/f"{name}.db")) as db:
            cli.init_schema(db); before = ingest(db,[meta,noise,old[0],noise,old[1],old[2],noise,*old[3:]])
            assert ingest(db,renumbered)==before or name.startswith("copied prefix"), name
            after = ingest(db,[*renumbered,*new])
            assert after[0][:4]==before[0] and [r[1] for r in after[0][4:]]==["continue","go on","third"], name
            assert after[1]==before[1] or name.startswith("copied prefix"), name
            assert set(before[2])<set(after[2]) and len(after[2])==2 and ingest(db,[*renumbered,*new])==after, name
            revised = ingest(db,[*renumbered[:-1],said(5,"assistant","second, revised"),*new])[0]; assert len(revised)==len(after[0])+1 and dict(r[:2] for r in revised)[before[0][3][0]]=="second, revised", name
            assert ingest(db,[*renumbered[:-1],said(5,"assistant","second, revised"),*new])[0]==revised, name
    # an archive in local time, as v0.11.5 stored it; a transcript whose times Codex moved past the archive
    for name, rows, clock in (("local time",[meta,noise,old[0],noise,old[1],old[2],noise,*old[3:]],"UPDATE messages SET created_at=created_at-INTERVAL 8 HOUR"),("later times",[meta,*({**r,"timestamp":"2026-01-01T09:00:00Z"} for r in old)],"SELECT 1")):
        with duckdb.connect(str(tmp_path/f"{name}.db")) as db:
            cli.init_schema(db); before = ingest(db,[meta,noise,old[0],noise,old[1],old[2],noise,*old[3:]]); db.execute(clock); after = ingest(db,[*rows,*({**r,"timestamp":r["timestamp"].replace("T00","T10")} for r in new)])
            assert [r[:2] for r in after[0]]==[*(r[:2] for r in before[0]),*(r[:2] for r in after[0][4:])] and [r[1] for r in after[0][4:]]==["continue","go on","third"], name
    with duckdb.connect(str(tmp_path/"mostly dropped.db")) as db:  # only the first message is left, so order cannot tell the new "continue" from the old one
        cli.init_schema(db); before = ingest(db,[meta,*old]); assert [r[1] for r in ingest(db,[meta,noise,old[0],*new])[0]]==[*(r[1] for r in before[0]),"continue","go on","third"]
    with duckdb.connect(str(tmp_path/"twice.db")) as db:  # renumbered twice, and the same text lands on the same line again
        cli.init_schema(db); ingest(db,[meta,*[noise]*9,*old]); first = ingest(db,[meta,*old,said(6,"user","continue")]); second = ingest(db,[meta,old[0],*old[3:],said(6,"user","continue"),noise,said(7,"user","continue")])
        assert second[0][:5]==first[0] and [r[1] for r in second[0]]==["go","first","continue","second","continue","continue"]


def test_fork_boundary_needs_evidence_from_its_ancestors(tmp_path):
    from ai_convos import cli
    home=tmp_path/"sessions"; home.mkdir(); G,P,C=(f"{n}"*8+"-0000-4000-8000-"+f"{n}"*12 for n in "123")
    turn=lambda t:{"type":"turn_context","payload":{"turn_id":t} if t else {}}; say=lambda x:{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":x}]}}
    def write(sid,rows,**meta): (path:=home/f"rollout-{sid}.jsonl").write_text("\n".join(json.dumps(r) for r in [{"type":"session_meta","payload":{"id":sid,**meta}},*rows])); return path
    own=lambda path:(lambda s:[m["content"] for m in s["msgs"] if json.loads(m["metadata"])["provider_index"]>=(json.loads(s["conv"]["metadata"]).get("fork_boundary") or 0)])(cli.parse_codex_session(path))
    g,p,c=[turn("g"),say("from g")],[turn("p"),say("from p")],[turn("c"),say("from c")]
    write(G,g); parent=write(P,p,forked_from_id=G); child=write(C,[*g,*p,*c],forked_from_id=P); assert own(child)==["from c"]  # the rewritten parent no longer holds what it had copied from g
    write(P,[turn(None),say("from p")]); assert own(write(C,[turn(None),say("from p"),turn(None),say("from c")],forked_from_id=P))==["from p","from c"]  # no turn ids: hide nothing
    parent.write_bytes(b'{"type":"turn_context"\xff}\n'); cli._codex_turns.cache_clear(); assert own(child)==["from p","from c"]  # an unreadable parent must not block its fork
