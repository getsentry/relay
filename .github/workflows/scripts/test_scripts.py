"""Run each workflow script as CI does, with stub commands that log their arguments."""

import json
import os
import subprocess
import sys
from pathlib import Path

SCRIPTS = Path(__file__).parent
REVISION = "0123abc"
IMAGE = f"us-central1-docker.pkg.dev/internal-sentry/relay/relay-pop:{REVISION}"
ASSETS = "gs://dicd-team-devinfra-cd--relay/deployment-assets/" f"{REVISION}/relay-pop"


def write_stub(path: Path, log: Path, stdout: str = "", exit_code: int = 0) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        f"with open({str(log)!r}, 'a') as log:\n"
        f"    log.write(json.dumps([{path.name!r}, *sys.argv[1:]]) + '\\n')\n"
        f"print({stdout!r})\n"
        f"sys.exit({exit_code})\n"
    )
    path.chmod(0o755)


def calls(log: Path) -> list[object]:
    if not log.exists():
        return []
    return [json.loads(line) for line in log.read_text().splitlines()]


def run_script(
    name: str, cwd: Path, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPTS / name)],
        cwd=cwd,
        env={"PATH": f"{cwd / 'bin'}{os.pathsep}{os.defpath}", **env},
        capture_output=True,
        text=True,
    )


def test_run_prek_passes_paths_literally(tmp_path: Path) -> None:
    log = tmp_path / "log"
    write_stub(tmp_path / ".venv/bin/prek", log)
    files = ["py/a.py", "docs/it's $(here).md"]

    result = run_script("run_prek.py", tmp_path, {"CHANGED_FILES": json.dumps(files)})

    assert result.returncode == 0, result.stderr
    assert calls(log) == [["prek", "run", "--files", *files]]


def test_run_prek_returns_hook_failure(tmp_path: Path) -> None:
    write_stub(tmp_path / ".venv/bin/prek", tmp_path / "log", exit_code=1)

    result = run_script("run_prek.py", tmp_path, {"CHANGED_FILES": '["a.py"]'})

    assert result.returncode == 1


def test_run_prek_skips_empty_list(tmp_path: Path) -> None:
    log = tmp_path / "log"
    write_stub(tmp_path / ".venv/bin/prek", log)

    result = run_script("run_prek.py", tmp_path, {"CHANGED_FILES": "[]"})

    assert result.returncode == 0, result.stderr
    assert calls(log) == []


def test_run_prek_rejects_other_json(tmp_path: Path) -> None:
    log = tmp_path / "log"
    write_stub(tmp_path / ".venv/bin/prek", log)

    result = run_script("run_prek.py", tmp_path, {"CHANGED_FILES": '"a.py"'})

    assert result.returncode != 0
    assert calls(log) == []


UPLOAD_ENV = {"IMAGE_NAME": "relay-pop", "REVISION": REVISION}


def test_upload_gocd_assets(tmp_path: Path) -> None:
    log = tmp_path / "log"
    write_stub(tmp_path / "bin/docker", log, stdout="relay 26.12.2")
    write_stub(tmp_path / "bin/gcloud", log)

    result = run_script("upload_gocd_assets.py", tmp_path, UPLOAD_ENV)

    assert result.returncode == 0, result.stderr
    assert (tmp_path / "release-name").read_text() == f"relay-pop@26.12.2+{REVISION}\n"
    assert calls(log) == [
        ["docker", "run", "--rm", IMAGE, "--version"],
        *(
            [
                "gcloud",
                "storage",
                "cp",
                "--no-clobber",
                f"{platform}/relay-debug.zip",
                f"{platform}/relay.src.zip",
                "release-name",
                f"{ASSETS}/{platform}/",
            ]
            for platform in ("linux/amd64", "linux/arm64")
        ),
    ]


def test_upload_gocd_assets_stops_without_version(tmp_path: Path) -> None:
    log = tmp_path / "log"
    write_stub(tmp_path / "bin/docker", log, stdout="relay")
    write_stub(tmp_path / "bin/gcloud", log)

    result = run_script("upload_gocd_assets.py", tmp_path, UPLOAD_ENV)

    assert result.returncode != 0
    assert calls(log) == [["docker", "run", "--rm", IMAGE, "--version"]]


def test_upload_gocd_assets_stops_on_failed_upload(tmp_path: Path) -> None:
    log = tmp_path / "log"
    write_stub(tmp_path / "bin/docker", log, stdout="relay 26.12.2")
    write_stub(tmp_path / "bin/gcloud", log, exit_code=1)

    result = run_script("upload_gocd_assets.py", tmp_path, UPLOAD_ENV)

    assert result.returncode != 0
    assert len(calls(log)) == 2
