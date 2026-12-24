#!/usr/bin/env python3
"""Publica en una rama los archivos que generó un workflow, sin pisar a nadie ni repetir el trabajo.

    git add data/...                                     # lo que se quiere publicar
    python scripts/ci/git_publish.py pack --id ID --message "..." --out DIR
    python scripts/ci/git_publish.py publish --bundle DIR --branch main

`pack` guarda lo que está en el índice de Git en una carpeta que se sube como artefacto. `publish` la aplica
sobre la versión más reciente de la rama y reintenta si el fallo es pasajero. Nunca usa force push.
Solo biblioteca estándar. Guía: docs/ci/publicacion_segura.md
"""
from __future__ import annotations

import argparse
import json
import os
import random
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Callable

OK, UNKNOWN, INVALID, CONFLICT, PERMISSION, EXHAUSTED = 0, 1, 2, 3, 4, 5
SCHEMA = "git_publish_bundle_v1"
TRAILER = "Publish-Id"
ABSENT = ("000000", "0" * 40)

# El orden importa: un límite de uso llega como 403 y una rama protegida llega como "rejected".
PATTERNS = (
    ("transient", r"rate limit|HTTP 429|error: 429"),
    ("permission", r"error: 40[13]\b|HTTP 40[13]\b|permission (to \S+ )?denied|authentication failed|could not read "
                   r"(username|password)|invalid username|GH006|GH013|protected branch|hook declined|refusing to allow"
                   r"|repository rule|repository not found|not authorized"),
    ("race", r"fetch first|non-fast-forward|stale info|cannot lock ref|failed to update ref|remote ref updated"),
    ("transient", r"could not resolve|timed out|timeout|connection (was )?(reset|refused|closed)|couldn't connect"
                  r"|failed to connect|error: 5\d\d|HTTP 5\d\d|RPC failed|early EOF|hung up|unexpected disconnect"
                  r"|internal server error|remote end closed|SSL_|GnuTLS|TLS connection|network is unreachable"),
)


class PublishError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code


class GitError(Exception):
    def __init__(self, args: tuple[str, ...], output: str) -> None:
        super().__init__(f"git {args[0]}: {output.strip()[-600:]}")
        self.kind = classify(output)


def classify(output: str) -> str:
    """Devuelve race, transient, permission o unknown. Lo que no se reconoce no se reintenta."""
    return next((kind for kind, pattern in PATTERNS if re.search(pattern, output, re.I)), "unknown")


def git(*args: str, data: bytes | None = None, env: dict[str, str] | None = None, timeout: int = 180) -> bytes:
    full = {**os.environ, "LC_ALL": "C", "GIT_TERMINAL_PROMPT": "0", **(env or {})}
    try:
        done = subprocess.run(["git", *args], input=data, env=full, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        raise GitError(args, f"timed out after {timeout}s") from exc
    if done.returncode:
        raise GitError(args, (done.stderr + done.stdout).decode("utf-8", "replace"))
    return done.stdout


def text(*args: str) -> str:
    return git(*args).decode("utf-8").strip()


def raw_diff(*args: str) -> dict[str, tuple[str, str]]:
    """Ruta -> (modo, blob) del lado nuevo. Una ruta borrada queda como ABSENT."""
    fields = git("diff", *args[:1], "--raw", "-z", "--no-abbrev", "--no-renames", *args[1:]).decode("utf-8").split("\0")
    changed = {}
    for meta, path in zip(fields[::2], fields[1::2]):
        _, mode, _, oid, _ = meta.split()
        changed[path] = (mode, oid)
    return changed


def pack(publish_id: str, message: str, out: Path) -> int:
    if not re.fullmatch(r"[\w.-]+", publish_id):
        raise PublishError(INVALID, "el id solo admite letras, números, punto, guion y guion bajo")
    files = raw_diff("--cached", "HEAD")
    (out / "blobs").mkdir(parents=True, exist_ok=True)
    for _, oid in files.values():
        if oid != ABSENT[1]:
            (out / "blobs" / oid).write_bytes(git("cat-file", "blob", oid))
    manifest = {"schema_version": SCHEMA, "id": publish_id, "message": message, "base": text("rev-parse", "HEAD"),
                "files": [{"path": p, "mode": m, "oid": o} for p, (m, o) in sorted(files.items())]}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    return len(files)


def load(bundle: Path) -> tuple[dict, dict[str, tuple[str, str]]]:
    """Lee el paquete y guarda sus archivos en Git. Un archivo alterado cambia de blob y se rechaza."""
    try:
        manifest = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
        if manifest["schema_version"] != SCHEMA:
            raise ValueError(f"versión {manifest['schema_version']}")
        want = {f["path"]: (f["mode"], f["oid"]) for f in manifest["files"]}
        for path, (_, oid) in want.items():
            if path.startswith("/") or {"..", ".git", ""} & set(path.split("/")):
                raise ValueError(f"ruta no permitida: {path}")
            if oid != ABSENT[1]:
                data = (bundle / "blobs" / oid).read_bytes()
                if git("hash-object", "-w", "--no-filters", "--stdin", data=data).decode().strip() != oid:
                    raise ValueError(f"contenido alterado: {path}")
        return {k: manifest[k] for k in ("id", "message", "base")}, want
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise PublishError(INVALID, f"paquete inválido: {exc}") from exc


def attempt_publish(meta: dict, want: dict[str, tuple[str, str]], remote: str, branch: str) -> str:
    """Un intento completo desde el estado real del remoto. Repetirlo nunca publica dos veces."""
    git("fetch", "--no-tags", remote, f"refs/heads/{branch}")
    tip, base = text("rev-parse", "FETCH_HEAD"), meta["base"]
    try:
        git("cat-file", "-e", f"{base}^{{commit}}")
    except GitError:
        git("fetch", "--no-tags", "--depth=1", remote, base)
    try:
        git("merge-base", "--is-ancestor", base, tip)
    except GitError as exc:
        raise PublishError(CONFLICT, f"{branch} ya no contiene la versión de partida {base[:8]}") from exc
    mark = f"{TRAILER}: {meta['id']}"
    if mark in git("log", "--format=%B", f"{base}..{tip}").decode("utf-8", "replace").splitlines():
        return f"ya estaba publicado en {branch}; no se repite"
    theirs = raw_diff(base, tip)
    clash = sorted(p for p, entry in want.items() if p in theirs and theirs[p] != entry)
    if clash:
        raise PublishError(CONFLICT, f"otro commit cambió {len(clash)} de estos archivos después de {base[:8]}: "
                                     + ", ".join(clash[:5]))
    if all(theirs.get(p) == entry for p, entry in want.items()):
        return f"{branch} ya tiene el mismo contenido; no hace falta otro commit"
    with tempfile.TemporaryDirectory() as tmp:  # índice aparte: no toca los archivos de trabajo
        env = {"GIT_INDEX_FILE": str(Path(tmp) / "index")}
        git("read-tree", tip, env=env)
        entries = "".join(f"{mode} {oid}\t{path}\0" for path, (mode, oid) in want.items())
        git("update-index", "-z", "--index-info", data=entries.encode("utf-8"), env=env)
        tree = git("write-tree", env=env).decode().strip()
    commit = text("commit-tree", tree, "-p", tip, "-m", meta["message"], "-m", mark)
    git("push", remote, f"{commit}:refs/heads/{branch}")
    return f"publicado en {branch} como {commit[:8]}"


def publish(bundle: Path, remote: str, branch: str, attempts: int = 6, base_delay: float = 2, max_delay: float = 60,
            sleep: Callable[[float], None] = time.sleep) -> str:
    meta, want = load(bundle)
    if not want:
        return "no hay cambios que publicar"
    for number in range(1, attempts + 1):
        try:
            return attempt_publish(meta, want, remote, branch)
        except GitError as exc:
            if exc.kind == "permission":
                raise PublishError(PERMISSION, f"sin permiso para publicar; reintentar no ayuda. {exc}") from exc
            if exc.kind == "unknown":
                raise PublishError(UNKNOWN, f"fallo de Git no reconocido; no se reintenta. {exc}") from exc
            if number == attempts:
                raise PublishError(EXHAUSTED, f"{attempts} intentos sin éxito ({exc.kind}). {exc}") from exc
            delay = min(max_delay, base_delay * 2 ** (number - 1)) * random.uniform(0.75, 1.25)
            print(f"Intento {number} de {attempts}: {exc.kind}. Espera {delay:.0f} s. {exc}", flush=True)
            sleep(delay)
    raise PublishError(INVALID, "attempts debe ser al menos 1")


def report(ok: bool, message: str) -> None:
    one_line = " ".join(message.split())
    print(one_line if ok else f"::error title=Publicación::{one_line}", flush=True)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(f"**Publicación:** {one_line}\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("pack")
    p.add_argument("--id", required=True)
    p.add_argument("--message", required=True)
    p.add_argument("--out", type=Path, required=True)
    p = commands.add_parser("publish")
    p.add_argument("--bundle", type=Path, required=True)
    p.add_argument("--remote", default="origin")
    p.add_argument("--branch", default="main")
    p.add_argument("--attempts", type=int, default=6)
    args = parser.parse_args(argv)
    try:
        if args.command == "pack":
            count = pack(args.id, args.message, args.out)
            if output := os.environ.get("GITHUB_OUTPUT"):
                with open(output, "a", encoding="utf-8") as handle:
                    handle.write(f"files={count}\n")
            report(True, f"{count} archivos guardados para publicar")
        else:
            report(True, publish(args.bundle, args.remote, args.branch, args.attempts))
        return OK
    except PublishError as exc:
        report(False, str(exc))
        return exc.code
    except GitError as exc:
        report(False, str(exc))
        return UNKNOWN


if __name__ == "__main__":
    sys.exit(main())
