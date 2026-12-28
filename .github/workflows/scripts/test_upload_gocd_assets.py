"""Run upload_gocd_assets.py with stub commands that log their arguments."""

import json
import os
import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).with_name("upload_gocd_assets.py")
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
    return [json.loads(line) for line in log.read_text().splitlines()]


def run_script(cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT)],
        cwd=cwd,
        env={
            "PATH": f"{cwd / 'bin'}{os.pathsep}{os.defpath}",
            "IMAGE_NAME": "relay-pop",
            "REVISION": REVISION,
        },
        capture_output=True,
        text=True,
    )


def test_upload_gocd_assets(tmp_path: Path) -> None:
    log = tmp_path / "log"
    write_stub(tmp_path / "bin/docker", log, stdout="relay 26.12.2")
    write_stub(tmp_path / "bin/gcloud", log)

    result = run_script(tmp_path)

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

    result = run_script(tmp_path)

    assert result.returncode != 0
    assert calls(log) == [["docker", "run", "--rm", IMAGE, "--version"]]


def test_upload_gocd_assets_stops_on_failed_upload(tmp_path: Path) -> None:
    log = tmp_path / "log"
    write_stub(tmp_path / "bin/docker", log, stdout="relay 26.12.2")
    write_stub(tmp_path / "bin/gcloud", log, exit_code=1)

    result = run_script(tmp_path)

    assert result.returncode != 0
    assert len(calls(log)) == 2
