"""File sync utilities for omp-fleet sessions.

Push files from the orchestrator to agent workspaces, and pull results back.
Uses rsync when available, falls back to tar-over-subprocess.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import tarfile
import tempfile
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


async def push_files(
    dest_dir: str | Path,
    paths: list[str],
    base_dir: str | Path | None = None,
    exclude: list[str] | None = None,
) -> dict[str, Any]:
    """Push files/directories to a destination directory.

    Args:
        dest_dir: Target directory (the agent's workspace)
        paths: Relative paths to push
        base_dir: Base directory for relative paths (default: cwd)
        exclude: Glob patterns to exclude

    Returns:
        { pushed: int, skipped: int, errors: list[str] }
    """
    dest = Path(dest_dir)
    base = Path(base_dir) if base_dir else Path.cwd()
    exclude = exclude or [".git", "__pycache__", "*.pyc", "node_modules", ".omp"]

    pushed = 0
    skipped = 0
    errors: list[str] = []

    # Try rsync first
    rsync = shutil.which("rsync")
    if rsync:
        for path in paths:
            src = base / path
            if not src.exists():
                skipped += 1
                continue

            cmd = [rsync, "-a", "--delete"]
            for pat in exclude:
                cmd.extend(["--exclude", pat])

            dest.mkdir(parents=True, exist_ok=True)
            cmd.extend([str(src) + ("/" if src.is_dir() else ""), str(dest / path) + ("/" if src.is_dir() else "")])

            proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            stdout, stderr = await proc.communicate()

            if proc.returncode == 0:
                pushed += 1
                logger.info("rsync: %s → %s", path, dest / path)
            else:
                errors.append(f"rsync failed for {path}: {stderr.decode()[:200]}")

        return {"pushed": pushed, "skipped": skipped, "errors": errors}

    # Fallback: tar over cp
    for path in paths:
        src = base / path
        if not src.exists():
            skipped += 1
            continue

        try:
            dest_path = dest / path
            if src.is_dir():
                if dest_path.exists():
                    shutil.rmtree(dest_path)
                shutil.copytree(src, dest_path, symlinks=True, ignore=shutil.ignore_patterns(*exclude),
                                copy_function=shutil.copy2, dirs_exist_ok=True)
            else:
                dest_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, dest_path)
            pushed += 1
        except Exception as e:
            errors.append(f"Failed to push {path}: {e}")

    return {"pushed": pushed, "skipped": skipped, "errors": errors}


async def pull_files(
    src_dir: str | Path,
    paths: list[str],
    dest_dir: str | Path,
) -> dict[str, Any]:
    """Pull files from a source directory to a local destination.

    Args:
        src_dir: Source directory (the agent's workspace)
        paths: Relative paths to pull
        dest_dir: Local destination directory

    Returns:
        { pulled: int, errors: list[str] }
    """
    src = Path(src_dir)
    dest = Path(dest_dir)
    pulled = 0
    errors: list[str] = []

    rsync = shutil.which("rsync")
    if rsync:
        for path in paths:
            src_path = src / path
            if not src_path.exists():
                continue

            dest.mkdir(parents=True, exist_ok=True)
            cmd = [rsync, "-a", str(src_path) + ("/" if src_path.is_dir() else ""), str(dest / path) + ("/" if src_path.is_dir() else "")]
            proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            stdout, stderr = await proc.communicate()

            if proc.returncode == 0:
                pulled += 1
            else:
                errors.append(f"rsync failed for {path}: {stderr.decode()[:200]}")
        return {"pulled": pulled, "errors": errors}

    for path in paths:
        src_path = src / path
        if not src_path.exists():
            continue
        try:
            dest_path = dest / path
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            if src_path.is_dir():
                if dest_path.exists():
                    shutil.rmtree(dest_path)
                shutil.copytree(src_path, dest_path, symlinks=True)
            else:
                shutil.copy2(src_path, dest_path)
            pulled += 1
        except Exception as e:
            errors.append(f"Failed to pull {path}: {e}")

    return {"pulled": pulled, "errors": errors}


async def create_archive(src_dir: str | Path, paths: list[str]) -> bytes:
    """Create a tar.gz archive of specified paths."""
    src = Path(src_dir)
    with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False) as tmp:
        tmp_path = tmp.name

    try:
        with tarfile.open(tmp_path, "w:gz") as tar:
            for path in paths:
                full = src / path
                if full.exists():
                    tar.add(full, arcname=path)

        with open(tmp_path, "rb") as f:
            return f.read()
    finally:
        os.unlink(tmp_path)


async def extract_archive(data: bytes, dest_dir: str | Path) -> list[str]:
    """Extract a tar.gz archive to a destination directory."""
    dest = Path(dest_dir)
    dest.mkdir(parents=True, exist_ok=True)
    extracted = []

    with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False) as tmp:
        tmp.write(data)
        tmp_path = tmp.name

    try:
        with tarfile.open(tmp_path, "r:gz") as tar:
            for member in tar.getmembers():
                tar.extract(member, dest)
                extracted.append(member.name)
        return extracted
    finally:
        os.unlink(tmp_path)


async def ssh_push(
    ssh_host: str,
    ssh_port: int,
    local_path: str | Path,
    remote_path: str,
    paths: list[str],
    exclude: list[str] | None = None,
) -> dict[str, Any]:
    """Push files from local to a remote host via rsync over SSH."""
    exclude = exclude or [".git", "__pycache__", "*.pyc", "node_modules", ".omp"]
    local = Path(local_path)
    pushed = 0
    errors: list[str] = []

    rsync = shutil.which("rsync")
    ssh_opt = f"ssh -p {ssh_port}"

    for path in paths:
        src = local / path
        if not src.exists():
            continue

        if rsync:
            cmd = [rsync, "-a", "--delete", "-e", ssh_opt,
                   str(src) + ("/" if src.is_dir() else ""),
                   f"{ssh_host}:{remote_path}/{path}" + ("/" if src.is_dir() else "")]
            for pat in exclude:
                cmd.insert(4, "--exclude")
                cmd.insert(5, pat)
            proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            _, stderr = await proc.communicate()
            if proc.returncode == 0:
                pushed += 1
            else:
                errors.append(f"rsync failed for {path}: {stderr.decode()[:200]}")
        else:
            errors.append(f"No rsync available for SSH push of {path}")

    return {"pushed": pushed, "errors": errors}