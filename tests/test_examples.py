"""The examples and the README quickstart are part of the contract: they run."""

import pathlib
import re
import runpy

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_the_echo_example_runs(capsys):
    runpy.run_path(str(ROOT / "examples" / "echo.py"), run_name="__main__")
    output = capsys.readouterr().out
    assert "[echo] echo: hello" in output
    assert "4 deliveries, 2 messages processed" in output


def test_the_pipeline_example_runs(capsys):
    runpy.run_path(str(ROOT / "examples" / "pipeline.py"), run_name="__main__")
    output = capsys.readouterr().out
    assert "flowchart LR" in output
    assert "supervisor restarted 'thermometer'" in output
    assert "late subscriber is told the average is" in output
    assert "system healthy: True, restarts: 1" in output


def test_the_readme_quickstart_runs(capsys):
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    block = re.search(r"```python\n(.*?)```", readme, re.S)
    assert block, "README.md has no python code block"
    exec(compile(block.group(1), "README quickstart", "exec"), {"__name__": "__main__"})
    assert "shout says: HELLO, BUS" in capsys.readouterr().out
