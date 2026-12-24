"""Recuperación al publicar desde Actions. Usa repositorios Git locales: sin red y sin entrenar nada."""
from __future__ import annotations

import importlib.util
import json
import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("git_publish", ROOT / "scripts/ci/git_publish.py")
gp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gp)

RACE = " ! [rejected]        main -> main (fetch first)\nerror: failed to push some refs"


def sh(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """remoto + runner (clon superficial, como actions/checkout) + otro (el bot que llega antes)."""
    for key, value in {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
                       "GIT_COMMITTER_EMAIL": "t@t", "GIT_CONFIG_GLOBAL": os.devnull}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    remote, seed, runner, other = (tmp_path / n for n in ("remote.git", "seed", "runner", "other"))
    sh(tmp_path, "init", "-q", "--bare", "-b", "main", str(remote))
    sh(tmp_path, "init", "-q", "-b", "main", str(seed))
    (seed / "reg.json").write_text("v0\n")
    (seed / "old.csv").write_text("viejo\n")
    for message in ("uno", "dos"):
        (seed / "n.txt").write_text(message)
        sh(seed, "add", "-A")
        sh(seed, "commit", "-qm", message)
    sh(seed, "push", "-q", str(remote), "main")
    sh(tmp_path, "clone", "-q", "--depth=1", f"file://{remote}", str(runner))
    sh(tmp_path, "clone", "-q", str(remote), str(other))
    monkeypatch.chdir(runner)
    return remote, runner, other


@pytest.fixture
def bundle(repo, tmp_path: Path) -> Path:
    _, runner, _ = repo
    (runner / "reg.json").write_text("v1\n")
    (runner / "nuevo ñ.bin").write_bytes(b"\x00\r\n\xff")
    (runner / "old.csv").unlink()
    sh(runner, "add", "-A")
    out = tmp_path / "bundle"
    assert gp.pack("run-1", "Registro", out) == 3
    return out


def concurrent(other: Path, path: str, content: str) -> str:
    sh(other, "pull", "-q")
    (other / path).write_text(content)
    sh(other, "add", "-A")
    sh(other, "commit", "-qm", f"bot {path} {content}")
    sh(other, "push", "-q")
    return sh(other, "rev-parse", "HEAD")


def commits(remote: Path) -> int:
    return int(sh(remote, "rev-list", "--count", "main"))


def intercept(monkeypatch, command: str, effects: list):
    """Cada efecto actúa sobre una llamada: None la deja pasar, un texto la hace fallar, una función la rodea."""
    real, calls = gp.git, []

    def fake(*args, **kwargs):
        if args[0] != command:
            return real(*args, **kwargs)
        calls.append(args)
        effect = effects[len(calls) - 1] if len(calls) <= len(effects) else None
        if callable(effect):
            return effect(lambda: real(*args, **kwargs))
        if effect:
            raise gp.GitError(args, effect)
        return real(*args, **kwargs)

    monkeypatch.setattr(gp, "git", fake)
    return calls


def run(bundle: Path, attempts: int = 6) -> tuple[str, list[float]]:
    waits: list[float] = []
    return gp.publish(bundle, "origin", "main", attempts=attempts, sleep=waits.append), waits


def test_publishes_changes_binaries_and_deletions(repo, bundle) -> None:
    remote, _, _ = repo
    message, waits = run(bundle)
    assert "publicado" in message and waits == []
    assert sh(remote, "show", "main:reg.json") == "v1"
    assert subprocess.run(["git", "show", "main:nuevo ñ.bin"], cwd=remote, capture_output=True).stdout == b"\x00\r\n\xff"
    assert "old.csv" not in sh(remote, "ls-tree", "--name-only", "main")
    assert "Publish-Id: run-1" in sh(remote, "log", "-1", "--format=%B", "main")


def test_the_real_failure_another_bot_pushed_during_training(repo, bundle) -> None:
    remote, _, other = repo
    theirs = concurrent(other, "heatmap.json", "bot")
    message, waits = run(bundle)
    assert "publicado" in message and waits == []  # se parte del remoto actual: ni siquiera hay choque
    assert sh(remote, "show", "main:heatmap.json") == "bot"
    assert sh(remote, "rev-parse", "main^") == theirs


def test_race_between_fetch_and_push_is_retried_on_the_new_tip(repo, bundle, monkeypatch) -> None:
    remote, _, other = repo

    def late_bot(push):
        concurrent(other, "heatmap.json", "bot")
        return push()  # Git rechaza de verdad este push

    calls = intercept(monkeypatch, "push", [late_bot])
    message, waits = run(bundle)
    assert "publicado" in message and len(calls) == 2 and len(waits) == 1
    assert sh(remote, "show", "main:heatmap.json") == "bot" and sh(remote, "show", "main:reg.json") == "v1"


def test_never_overwrites_a_concurrent_change_to_the_same_file(repo, bundle, monkeypatch) -> None:
    remote, _, other = repo
    theirs = concurrent(other, "reg.json", "de otro")
    calls = intercept(monkeypatch, "push", [])
    with pytest.raises(gp.PublishError, match="reg.json") as error:
        run(bundle)
    assert error.value.code == gp.CONFLICT and calls == []
    assert sh(remote, "rev-parse", "main") == theirs


def test_rewritten_history_is_a_conflict(repo, bundle) -> None:
    remote, _, other = repo
    sh(other, "commit", "-q", "--amend", "-m", "otra historia")
    sh(other, "push", "-qf")
    with pytest.raises(gp.PublishError) as error:
        run(bundle)
    assert error.value.code == gp.CONFLICT


def test_running_twice_publishes_once(repo, bundle) -> None:
    remote, _, other = repo
    run(bundle)
    concurrent(other, "reg.json", "v2 posterior")  # alguien avanzó después de publicar
    before = commits(remote)
    assert "ya estaba publicado" in run(bundle)[0]
    assert commits(remote) == before and sh(remote, "show", "main:reg.json") == "v2 posterior"


def test_push_accepted_but_reply_lost_is_not_duplicated(repo, bundle, monkeypatch) -> None:
    remote, _, _ = repo
    before = commits(remote)

    def lost_reply(push):
        push()
        raise gp.GitError(("push",), "fatal: the remote end hung up unexpectedly")

    calls = intercept(monkeypatch, "push", [lost_reply])
    message, waits = run(bundle)
    assert "ya estaba publicado" in message and len(calls) == 1 and len(waits) == 1
    assert commits(remote) == before + 1


def test_same_content_already_there_makes_no_commit(repo, tmp_path) -> None:
    remote, runner, other = repo
    (runner / "reg.json").write_text("v1")
    sh(runner, "add", "-A")
    gp.pack("run-2", "Registro", tmp_path / "b")
    theirs = concurrent(other, "reg.json", "v1")
    assert "mismo contenido" in run(tmp_path / "b")[0]
    assert sh(remote, "rev-parse", "main") == theirs


def test_transient_errors_back_off_and_recover(repo, bundle, monkeypatch) -> None:
    monkeypatch.setattr(gp.random, "uniform", lambda a, b: 1)
    intercept(monkeypatch, "fetch", ["Could not resolve host: github.com", "The requested URL returned error: 503"])
    intercept(monkeypatch, "push", ["RPC failed; HTTP 500", None])
    message, waits = run(bundle)
    assert "publicado" in message and waits == [2, 4, 8]


def test_retries_are_limited_and_the_bundle_still_works_later(repo, bundle, monkeypatch) -> None:
    remote, _, _ = repo
    monkeypatch.setattr(gp.random, "uniform", lambda a, b: 1)
    calls = intercept(monkeypatch, "push", [RACE] * 8)
    waits: list[float] = []
    with pytest.raises(gp.PublishError) as error:
        gp.publish(bundle, "origin", "main", attempts=8, sleep=waits.append)
    assert error.value.code == gp.EXHAUSTED and len(calls) == 8
    assert waits == [2, 4, 8, 16, 32, 60, 60]
    assert "publicado" in run(bundle)[0]  # lo que hace "Re-run failed jobs"
    assert sh(remote, "show", "main:reg.json") == "v1"


@pytest.mark.parametrize(("output", "code"), [
    ("remote: Permission to o/r.git denied to github-actions[bot].\nerror: 403", gp.PERMISSION),
    ("remote: error: GH006: Protected branch update failed\n ! [remote rejected] main -> main", gp.PERMISSION),
    ("fatal: algo que nadie ha visto", gp.UNKNOWN),
])
def test_permanent_and_unknown_errors_are_not_retried(repo, bundle, monkeypatch, output, code) -> None:
    calls = intercept(monkeypatch, "push", [output] * 3)
    waits: list[float] = []
    with pytest.raises(gp.PublishError) as error:
        gp.publish(bundle, "origin", "main", sleep=waits.append)
    assert error.value.code == code and len(calls) == 1 and waits == []


@pytest.mark.parametrize(("output", "kind"), [
    (RACE, "race"),
    (" ! [remote rejected] main -> main (cannot lock ref 'refs/heads/main': is at a but expected b)", "race"),
    ("You have exceeded a secondary rate limit\nerror: 403", "transient"),
    ("fatal: unable to access: Connection reset by peer", "transient"),
    ("timed out after 180s", "transient"),
    ("fatal: could not read Username for 'https://github.com'", "permission"),
    (" ! [remote rejected] main -> main (pre-receive hook declined)", "permission"),
])
def test_classification(output, kind) -> None:
    assert gp.classify(output) == kind


def test_rejects_damaged_or_unsafe_bundles(repo, bundle) -> None:
    manifest = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
    blob = next((bundle / "blobs").iterdir())
    original = blob.read_bytes()
    blob.write_bytes(original + b"x")
    with pytest.raises(gp.PublishError, match="alterado") as error:
        run(bundle)
    assert error.value.code == gp.INVALID
    blob.write_bytes(original)
    manifest["files"][0]["path"] = "../fuera"
    (bundle / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(gp.PublishError, match="no permitida"):
        run(bundle)


def test_does_not_touch_the_working_tree_or_force(repo, bundle, monkeypatch) -> None:
    _, runner, _ = repo
    before = sh(runner, "status", "--porcelain"), sh(runner, "rev-parse", "HEAD")
    calls = intercept(monkeypatch, "push", [])
    run(bundle)
    assert (sh(runner, "status", "--porcelain"), sh(runner, "rev-parse", "HEAD")) == before
    assert not any("force" in a or a == "-f" or a.startswith("+") for call in calls for a in call)


def test_cli_exit_codes_and_empty_bundle(repo, tmp_path, monkeypatch, capsys) -> None:
    output = tmp_path / "out"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    assert gp.main(["pack", "--id", "run-3", "--message", "m", "--out", str(tmp_path / "vacio")]) == gp.OK
    assert output.read_text() == "files=0\n"
    assert gp.main(["publish", "--bundle", str(tmp_path / "vacio")]) == gp.OK
    assert gp.main(["publish", "--bundle", str(tmp_path / "no-existe")]) == gp.INVALID
    assert "::error" in capsys.readouterr().out


def test_workflow_separates_training_from_publishing() -> None:
    content = (ROOT / ".github/workflows/train_model.yml").read_text(encoding="utf-8")
    train, publish = content.split("  publish-registry:\n")
    assert "git push" not in content and "--force" not in content
    assert "contents: write" not in train and "contents: write" in publish
    assert "needs: train-model" in publish and "train-model-suite" not in publish and "pip install" not in publish
    assert train.index("git_publish.py pack") < train.index("name: Upload model registry updates")
