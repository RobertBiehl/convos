"""Inline results survive the same archive round trip as files."""
import json
from typer.testing import CliRunner
from ai_convos_orchestrate import app, store

def test_inline_result_and_stdin(tmp_path):
    runner = CliRunner()
    sid = json.loads(runner.invoke(app, ["--json", "join", "--title", "Review", "--provider", "codex", "--provider-session", "inline", "--cwd", str(tmp_path)]).stdout)["session"]
    for n, value in enumerate(("https://example.org is markdown", "-"), 1):
        result = runner.invoke(app, ["-s", sid, "--json", "attach", "--text", value], input="from stdin\n")
        assert result.exit_code == 0, result.exception
        assert json.loads(result.stdout)["attachment"] == f"a{n}"
    store.rebuild(sid)
    for result, expected in zip(store.load(sid)["attachments"].values(), ["https://example.org is markdown", "from stdin\n"], strict=True):
        assert result["kind"] == "markdown" and store.body_path(result["hash"]).read_text() == expected
