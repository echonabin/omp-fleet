"""Device provisioning engine for omp-fleet.

Runs a checklist-based setup on remote hosts: SSH key auth, app installation,
omp config sync, and verification. Each step is idempotent — re-running skips
already-completed work.

Provisioning steps (in order):
  1. ssh_connectivity   — verify SSH connection (may prompt user for password)
  2. ssh_key_auth       — set up passwordless key-based authentication
  3. install_omp        — ensure omp binary exists on remote
  4. sync_omp_config    — rsync omp config directory to remote
  5. install_gh         — ensure gh CLI exists (auth requires manual intervention)
  6. install_basics     — python3, rsync, git — minimum swarm requirements
  7. verify_all         — final health check, collect app versions
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger(__name__)


# ── Checklist definition ──────────────────────────────────

@dataclass
class ProvisionStep:
    key: str
    label: str
    description: str
    # If True, this step needs user interaction (password prompt, auth URL)
    needs_user: bool = False


PROVISION_STEPS: list[ProvisionStep] = [
    ProvisionStep("ssh_connectivity", "SSH connectivity",
                  "Verify SSH connection to remote host"),
    ProvisionStep("ssh_key_auth", "SSH key authentication",
                  "Set up passwordless key-based SSH auth"),
    ProvisionStep("install_omp", "Install omp",
                  "Ensure omp binary is installed on remote"),
    ProvisionStep("sync_omp_config", "Sync omp config",
                  "Copy omp configuration to remote device"),
    ProvisionStep("install_gh", "Install gh CLI",
                  "Ensure GitHub CLI is available (manual auth required)"),
    ProvisionStep("install_basics", "Core dependencies",
                  "Install python3, rsync, git — minimum for swarm ops"),
    ProvisionStep("verify_all", "Verify installation",
                  "Health check — collect app versions and confirm readiness"),
]


@dataclass
class ProvisionResult:
    host_name: str
    status: str  # 'ready', 'provisioning', 'error', 'needs_user'
    current_step: str
    step_index: int
    total_steps: int
    installed_apps: dict[str, str] = field(default_factory=dict)
    ssh_key_auth: bool = False
    omp_config_synced: bool = False
    errors: list[str] = field(default_factory=list)
    message: str = ""


# ── SSH helpers ───────────────────────────────────────────

def _ssh_host_str(host_config: Any) -> str:
    """Best-effort SSH destination string from a HostConfig."""
    ssh_host = getattr(host_config, "ssh_host", "") or getattr(host_config, "name", "")
    ssh_port = getattr(host_config, "ssh_port", 22) or 22
    if ssh_port != 22:
        return f"{ssh_host} -p {ssh_port}"
    return ssh_host


def run_ssh(
    host_config: Any,
    command: str,
    *,
    timeout: float = 30.0,
    check: bool = False,
    capture_stderr: bool = True,
    tty: bool = False,
) -> subprocess.CompletedProcess:
    """Run a command on a remote host via SSH.

    With ``tty=True`` the user sees the remote output live (useful for
    interactive steps like password prompts). Returns a CompletedProcess
    with stdout and stderr captured (or '' when tty=True since the user
    sees it in their terminal).
    """
    ssh_target = _ssh_host_str(host_config)
    ssh_args = ["ssh"]
    if tty:
        ssh_args.append("-t")
    else:
        ssh_args.append("-T")
        ssh_args.extend(["-o", "StrictHostKeyChecking=accept-new"])
        ssh_args.extend(["-o", "ConnectTimeout=10"])

    # Handle port in ssh_host string (e.g. "user@host -p 2222")
    ssh_args.extend(ssh_target.split())
    ssh_args.append(command)

    logger.debug("SSH: %s", " ".join(ssh_args))

    try:
        if tty:
            # Interactive — user interacts directly, no capture
            proc = subprocess.run(ssh_args, timeout=timeout, check=False)
            return proc
        else:
            return subprocess.run(
                ssh_args,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=check,
            )
    except subprocess.TimeoutExpired:
        raise TimeoutError(f"SSH to {ssh_target} timed out after {timeout}s")


# ── Key management ────────────────────────────────────────

def ensure_ssh_key(identity_file: str | None = None) -> str:
    """Ensure an SSH key exists for swarm use, creating one if needed.

    Returns the path to the private key file.
    """
    if identity_file and Path(identity_file).exists():
        return identity_file

    key_dir = Path.home() / ".ssh" / "omp-fleet"
    key_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    key_path = key_dir / "swarm_key"
    pub_path = key_dir / "swarm_key.pub"

    if key_path.exists():
        # Ensure correct permissions
        key_path.chmod(0o600)
        return str(key_path)

    logger.info("Generating new SSH key for swarm: %s", key_path)
    subprocess.run(
        [
            "ssh-keygen",
            "-t", "ed25519",
            "-f", str(key_path),
            "-N", "",
            "-C", "omp-fleet-swarm",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    key_path.chmod(0o600)
    return str(key_path)


def copy_ssh_key(host_config: Any, identity_file: str) -> bool:
    """Copy the swarm SSH key to a remote host using ssh-copy-id.

    This step prompts the user for the remote password (first time only).
    Returns True on success.
    """
    key_pub = f"{identity_file}.pub"
    if not Path(key_pub).exists():
        logger.error("Public key not found: %s", key_pub)
        return False

    ssh_target = _ssh_host_str(host_config)
    logger.info("Copying SSH key to %s (you will be prompted for the password once)", ssh_target)

    result = subprocess.run(
        [
            "ssh-copy-id",
            "-i", key_pub,
            "-o", "StrictHostKeyChecking=accept-new",
            *ssh_target.split(),
        ],
        capture_output=False,  # let user see the password prompt
        text=True,
        timeout=60.0,
        check=False,
    )
    return result.returncode == 0


def test_key_auth(host_config: Any, identity_file: str) -> bool:
    """Verify passwordless SSH key auth works."""
    result = run_ssh(
        host_config,
        "echo swarm-ok",
        timeout=15.0,
    )
    return result.returncode == 0 and "swarm-ok" in result.stdout


# ── App detection & installation ──────────────────────────

async def check_remote_app(
    host_config: Any, app_name: str, version_flag: str = "--version"
) -> str | None:
    """Check if an app is installed on the remote and return its version string."""
    try:
        result = run_ssh(host_config, f"{app_name} {version_flag} 2>&1 || echo NOT_FOUND", timeout=15.0)
        output = result.stdout.strip()
        if "NOT_FOUND" in output or result.returncode != 0:
            return None
        # Return first line of version output (some tools are verbose)
        return output.split("\n")[0].strip()[:120]
    except TimeoutError:
        return None


def install_omp_remote(host_config: Any) -> bool:
    """Install omp on the remote host using the one-liner install script.

    This runs the official omp install command on the remote.
    """
    logger.info("Installing omp on %s...", host_config.name)
    result = run_ssh(
        host_config,
        "bash -c 'curl -fsSL https://omp.sh/install.sh | bash' 2>&1",
        timeout=120.0,
    )
    if result.returncode == 0:
        # Move binary to standard location if needed
        run_ssh(
            host_config,
            "mkdir -p ~/.local/bin && command -v omp >/dev/null 2>&1 || echo 'omp install may have failed'",
            timeout=10.0,
        )
    return result.returncode == 0


def sync_omp_config(host_config: Any) -> bool:
    """Rsync the local omp config directory to the remote host."""
    local_config = Path.home() / ".config" / "omp"
    if not local_config.exists():
        logger.warning("Local omp config not found at %s", local_config)
        return False

    ssh_target = _ssh_host_str(host_config)
    logger.info("Syncing omp config to %s...", ssh_target)

    # Build rsync command: ensure remote .config/omp dir exists, then sync
    remote_dest = f"{ssh_target.split()[0]}:.config/"
    result = subprocess.run(
        [
            "rsync",
            "-avz",
            "--mkpath",
            "-e", "ssh -o StrictHostKeyChecking=accept-new",
            str(local_config) + "/",
            remote_dest + "omp/",
        ],
        capture_output=True,
        text=True,
        timeout=60.0,
        check=False,
    )
    if result.returncode != 0:
        logger.error("rsync failed: %s", result.stderr[:200])
        return False
    logger.info("omp config synced successfully")
    return True


def install_gh_remote(host_config: Any) -> bool:
    """Install GitHub CLI on the remote host (best-effort by OS)."""
    logger.info("Installing gh CLI on %s...", host_config.name)

    # Detect OS and install accordingly
    os_check = run_ssh(host_config, "uname -s", timeout=10.0)
    os_name = os_check.stdout.strip().lower()

    if "linux" in os_name:
        cmd = (
            "(type -p wget >/dev/null || command -v curl >/dev/null) && "
            "curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg "
            "| sudo dd of=/usr/share/keyrings/githubcli-archive-keyring.gpg 2>/dev/null && "
            "sudo chmod go+r /usr/share/keyrings/githubcli-archive-keyring.gpg && "
            'echo "deb [signed-by=/usr/share/keyrings/githubcli-archive-keyring.gpg] '
            "https://cli.github.com/packages stable main\" "
            "| sudo tee /etc/apt/sources.list.d/github-cli.list > /dev/null && "
            "sudo apt-get update -qq && sudo apt-get install -y -qq gh 2>&1"
        )
    elif "darwin" in os_name:
        cmd = "brew install gh 2>&1"
    else:
        logger.warning("Unknown OS %s — skipping gh install", os_name)
        return False

    result = run_ssh(host_config, f"bash -c '{cmd}'", timeout=120.0)
    return result.returncode == 0


def install_basics_remote(host_config: Any) -> bool:
    """Ensure core swarm dependencies are installed on the remote."""
    logger.info("Checking core dependencies on %s...", host_config.name)

    os_check = run_ssh(host_config, "uname -s", timeout=10.0)
    os_name = os_check.stdout.strip().lower()

    if "linux" in os_name:
        # Check which package manager is available
        pm_check = run_ssh(
            host_config,
            "command -v apt-get >/dev/null && echo apt; "
            "command -v pacman >/dev/null && echo pacman; "
            "command -v dnf >/dev/null && echo dnf; "
            "command -v apk >/dev/null && echo apk",
            timeout=10.0,
        )
        pm = pm_check.stdout.strip().split("\n")[0] if pm_check.stdout.strip() else "apt"

        pkgs = ["python3", "rsync", "git"]
        if pm == "apt":
            cmd = f"sudo apt-get update -qq && sudo apt-get install -y -qq {' '.join(pkgs)} 2>&1"
        elif pm == "pacman":
            cmd = f"sudo pacman -S --noconfirm {' '.join(pkgs)} 2>&1"
        elif pm == "dnf":
            cmd = f"sudo dnf install -y {' '.join(pkgs)} 2>&1"
        elif pm == "apk":
            cmd = f"sudo apk add {' '.join(pkgs)} 2>&1"
        else:
            cmd = f"sudo apt-get update -qq && sudo apt-get install -y -qq {' '.join(pkgs)} 2>&1"
    elif "darwin" in os_name:
        cmd = "brew install python3 rsync git 2>&1"
    else:
        logger.warning("Unknown OS %s — skipping basics install", os_name)
        return False

    result = run_ssh(host_config, f"bash -c '{cmd}'", timeout=120.0)
    return result.returncode == 0


# ── Provisioning orchestrator ─────────────────────────────

REQUIRED_APPS = {
    "omp": "--version",
    "gh": "--version",
    "python3": "--version",
    "rsync": "--version",
    "git": "--version",
}

# Steps that can run non-interactively (no user needed)
_AUTO_STEPS: set[str] = {"ssh_connectivity", "install_omp", "sync_omp_config",
                           "install_gh", "install_basics", "verify_all"}


async def provision_host(
    host_config: Any,
    db: Any,
    *,
    identity_file: str | None = None,
    user_prompt: Callable | None = None,
    on_step: Callable | None = None,
) -> ProvisionResult:
    """Run the full provisioning checklist against a remote host.

    Idempotent: completed steps are skipped on re-run. Steps that require
    user interaction (SSH key copy with password) are handled via
    ``user_prompt`` callback. Progress is reported via ``on_step``.

    Parameters
    ----------
    host_config : HostConfig
        The host to provision.
    db : SwarmDB
        Database for persisting provisioning state.
    identity_file : str | None
        Path to SSH private key. Auto-created if None.
    user_prompt : Callable | None
        Called with (message: str) when user action is needed.
        Return True to continue, False to abort.
    on_step : Callable | None
        Called with (step_key: str, status: str, detail: str) for progress.
    """
    host_name = host_config.name
    db.init_provision(host_name)

    def _report(step_key: str, status: str, detail: str = ""):
        if on_step:
            on_step(step_key, status, detail)

    # Ensure we have an SSH key
    key_path = ensure_ssh_key(identity_file)

    installed: dict[str, str] = {}
    errors: list[str] = []
    ssh_key_ok = False
    config_synced = False

    for i, step in enumerate(PROVISION_STEPS):
        _report(step.key, "running", step.description)

        try:
            if step.key == "ssh_connectivity":
                result = run_ssh(host_config, "echo connected", timeout=15.0)
                ok = result.returncode == 0 and "connected" in result.stdout
                if not ok:
                    errors.append("SSH connectivity check failed")
                    if user_prompt:
                        user_prompt(f"Cannot connect to {host_name} via SSH. Check hostname and network.")
                    db.update_provision(host_name, status="error", add_error="SSH connectivity failed")
                    _report(step.key, "error", "Cannot reach host")
                    return ProvisionResult(
                        host_name=host_name, status="error", current_step=step.key,
                        step_index=i, total_steps=len(PROVISION_STEPS),
                        installed_apps=installed, ssh_key_auth=False,
                        omp_config_synced=False, errors=errors,
                        message=f"SSH to {host_name} failed",
                    )
                _report(step.key, "done", "SSH works")

            elif step.key == "ssh_key_auth":
                # Check if key auth already works
                if test_key_auth(host_config, key_path):
                    ssh_key_ok = True
                    _report(step.key, "done", "Already configured")
                    db.update_provision(host_name, step=step.key, step_index=i, ssh_key_auth=1)
                    continue

                # Need user to enter password once
                if user_prompt:
                    user_prompt(
                        f"\n=== SSH Key Setup for {host_name} ===\n"
                        "The swarm needs passwordless SSH access to this device.\n"
                        "You will be prompted for the remote password ONCE.\n"
                        "After that, all communication uses key-based auth."
                    )

                ok = copy_ssh_key(host_config, key_path)
                if not ok:
                    errors.append("ssh-copy-id failed")
                    db.update_provision(host_name, step=step.key, step_index=i, ssh_key_auth=-1,
                                        add_error="ssh-copy-id returned non-zero")
                    if user_prompt:
                        should_retry = user_prompt(
                            f"SSH key copy to {host_name} failed. Retry? (check password/cancel)"
                        )
                        if should_retry:
                            ok = copy_ssh_key(host_config, key_path)

                if ok and test_key_auth(host_config, key_path):
                    ssh_key_ok = True
                    db.update_provision(host_name, step=step.key, step_index=i, ssh_key_auth=1)
                    _report(step.key, "done", "Key auth active")
                else:
                    errors.append("Key auth verification failed")
                    db.update_provision(host_name, step=step.key, step_index=i, ssh_key_auth=-1,
                                        add_error="Key auth test failed after copy")
                    _report(step.key, "error", "Key auth not working")

            elif step.key == "install_omp":
                omp_bin = getattr(host_config, "omp_binary", "omp")
                omp_ver = await check_remote_app(host_config, omp_bin)
                if omp_ver:
                    installed["omp"] = omp_ver
                    _report(step.key, "done", f"Found: {omp_ver}")
                else:
                    ok = install_omp_remote(host_config)
                    if ok:
                        omp_ver = await check_remote_app(host_config, omp_bin)
                        installed["omp"] = omp_ver or "installed"
                        _report(step.key, "done", f"Installed: {installed['omp']}")
                    else:
                        errors.append("omp installation failed")
                        db.update_provision(host_name, add_error="omp install failed")
                        _report(step.key, "error", "Install failed")

            elif step.key == "sync_omp_config":
                ok = sync_omp_config(host_config)
                if ok:
                    config_synced = True
                    db.update_provision(host_name, step=step.key, step_index=i, omp_config_synced=True)
                    _report(step.key, "done", "Config synced")
                else:
                    errors.append("omp config sync failed")
                    db.update_provision(host_name, add_error="rsync failed")
                    _report(step.key, "error", "Sync failed")

            elif step.key == "install_gh":
                gh_ver = await check_remote_app(host_config, "gh")
                if gh_ver:
                    installed["gh"] = gh_ver
                    _report(step.key, "done", f"Found: {gh_ver}")
                else:
                    ok = install_gh_remote(host_config)
                    if ok:
                        gh_ver = await check_remote_app(host_config, "gh")
                        installed["gh"] = gh_ver or "installed"
                        _report(step.key, "done", f"Installed: {installed['gh']}")
                    else:
                        errors.append("gh installation failed")
                        _report(step.key, "error", "Install failed")
                        # Not fatal — gh is optional for swarm ops

            elif step.key == "install_basics":
                ok = install_basics_remote(host_config)
                if ok:
                    for app in ["python3", "rsync", "git"]:
                        ver = await check_remote_app(host_config, app)
                        if ver:
                            installed[app] = ver
                    _report(step.key, "done", f"Core deps: {', '.join(installed.get(a, '?') for a in ['python3','rsync','git'])}")
                else:
                    errors.append("Core dependency install failed")
                    _report(step.key, "error", "Dep install failed")

            elif step.key == "verify_all":
                # Collect all versions, confirm readiness
                for app, flag in REQUIRED_APPS.items():
                    if app not in installed:
                        app_path = getattr(host_config, "omp_binary", "omp") if app == "omp" else app
                        ver = await check_remote_app(host_config, app_path, flag)
                        if ver:
                            installed[app] = ver

                missing = [a for a in REQUIRED_APPS if a not in installed]
                if missing:
                    errors.append(f"Missing apps: {', '.join(missing)}")

                if ssh_key_ok and config_synced and not missing:
                    db.update_provision(
                        host_name,
                        status="ready",
                        step=step.key,
                        step_index=i,
                        installed_apps=installed,
                        ssh_key_auth=1,
                        omp_config_synced=True,
                    )
                    _report(step.key, "done", f"Ready — {len(installed)} apps verified")
                else:
                    problems = []
                    if not ssh_key_ok:
                        problems.append("no key auth")
                    if not config_synced:
                        problems.append("no omp config")
                    if missing:
                        problems.append(f"missing: {', '.join(missing)}")
                    _report(step.key, "warning", "; ".join(problems))

        except TimeoutError as e:
            errors.append(f"Step {step.key} timed out: {e}")
            _report(step.key, "error", "Timed out")
        except Exception as e:
            errors.append(f"Step {step.key} failed: {e}")
            logger.exception("Provision step %s failed", step.key)
            _report(step.key, "error", str(e)[:100])

    # Determine final status
    if not errors:
        final_status = "ready"
        message = "Device fully provisioned and ready for swarm operations"
    elif ssh_key_ok and config_synced:
        final_status = "ready"  # ready with minor warnings
        message = f"Provisioned with {len(errors)} warnings"
    else:
        final_status = "error"
        message = f"Provisioning failed: {'; '.join(errors[:3])}"

    db.update_provision(
        host_name,
        status=final_status,
        step="verify_all",
        step_index=len(PROVISION_STEPS),
        installed_apps=installed,
        ssh_key_auth=1 if ssh_key_ok else -1,
        omp_config_synced=config_synced,
    )

    return ProvisionResult(
        host_name=host_name,
        status=final_status,
        current_step="verify_all",
        step_index=len(PROVISION_STEPS),
        total_steps=len(PROVISION_STEPS),
        installed_apps=installed,
        ssh_key_auth=ssh_key_ok,
        omp_config_synced=config_synced,
        errors=errors,
        message=message,
    )


async def quick_provision_check(host_config: Any, db: Any) -> ProvisionResult:
    """Lightweight check: is this host provisioned? Faster than full provision.

    Returns a snapshot — does not modify state beyond recording first-seen.
    """
    host_name = host_config.name
    db.init_provision(host_name)

    state = db.get_provision(host_name)
    if state and state["status"] == "ready":
        return ProvisionResult(
            host_name=host_name,
            status="ready",
            current_step="verify_all",
            step_index=len(PROVISION_STEPS),
            total_steps=len(PROVISION_STEPS),
            installed_apps=state.get("installed_apps", {}),
            ssh_key_auth=bool(state.get("ssh_key_auth")),
            omp_config_synced=bool(state.get("omp_config_synced")),
            message="Already provisioned",
        )

    # Quick checks
    installed: dict[str, str] = {}
    for app, flag in REQUIRED_APPS.items():
        # Use host-configured omp_binary path for omp check
        app_path = getattr(host_config, "omp_binary", "omp") if app == "omp" else app
        ver = await check_remote_app(host_config, app_path, flag)
        if ver:
            installed[app] = ver

    key_path = ensure_ssh_key()
    ssh_key_ok = test_key_auth(host_config, key_path)

    is_ready = ssh_key_ok and "omp" in installed
    if is_ready:
        db.update_provision(host_name, status="ready", installed_apps=installed, ssh_key_auth=1)

    return ProvisionResult(
        host_name=host_name,
        status="ready" if is_ready else "new",
        current_step=state.get("step", "ssh_connectivity") if state else "ssh_connectivity",
        step_index=state.get("step_index", 0) if state else 0,
        total_steps=len(PROVISION_STEPS),
        installed_apps=installed,
        ssh_key_auth=ssh_key_ok,
        omp_config_synced=False,
        message="Quick check complete" if (ssh_key_ok and "omp" in installed) else "Needs provisioning",
    )