import subprocess
import sys
from pathlib import Path
from typing import List

from crawlos.cli._template_init import get_templates_directory
from crawlos.cli.cli import _resolve_project_name_and_template


def test_resolve_project_name_and_template() -> None:
    git_templates = ["crawlos-toolbox", "crawlos-app-starter"]
    templates_dir = get_templates_directory()

    # crawlos init my-app -t crawlos-toolbox
    project_name, template = _resolve_project_name_and_template(
        project_name="my-app",
        template="crawlos-toolbox",
        config=False,
        git_templates=git_templates,
        templates_dir=templates_dir,
    )
    assert project_name == "my-app"
    assert template == "crawlos-toolbox"

    # crawlos init -t crawlos-toolbox
    project_name, template = _resolve_project_name_and_template(
        project_name=None,
        template="crawlos-toolbox",
        config=False,
        git_templates=git_templates,
        templates_dir=templates_dir,
    )
    assert project_name == "crawlos-toolbox"
    assert template == "crawlos-toolbox"


def _run_crawlos_start(
    tmp_path: Path, start_commands: List[str]
) -> "subprocess.CompletedProcess[str]":
    # Run in a child process: `crawlos start` installs signal handlers that must not leak into pytest.
    commands = "".join(f"    - {c!r}\n" for c in start_commands)
    (tmp_path / "crawlos-config.yaml").write_text(
        f"name: start-test\nruntimeConfig:\n  start:\n{commands}"
    )
    return subprocess.run(
        [sys.executable, "-m", "crawlos.cli.cli", "start"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_start_exits_zero_when_commands_succeed(tmp_path: Path) -> None:
    result = _run_crawlos_start(tmp_path, ["echo first", "echo second"])
    assert result.returncode == 0, result.stdout + result.stderr
    # Match whole lines: "Executing: echo first" also contains "first".
    lines = result.stdout.splitlines()
    assert "first" in lines and "second" in lines


def test_start_propagates_failing_command_exit_code(tmp_path: Path) -> None:
    result = _run_crawlos_start(tmp_path, ["echo first; exit 3", "echo second"])
    assert result.returncode == 3, result.stdout + result.stderr
    lines = result.stdout.splitlines()
    assert "first" in lines
    # Commands after the failing one do not run.
    assert "second" not in lines
    assert "Executing: echo second" not in lines
