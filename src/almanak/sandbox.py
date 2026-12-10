"""OS-enforced isolation for the local strategy worker."""

import json
import shutil
import sys
import sysconfig
from pathlib import Path

from almanak.worker_policy import SINGLE_THREADED


def shared_prefixes() -> frozenset[Path]:
    """Host-wide prefixes that must never be mounted whole into the strategy sandbox."""
    candidates = [Path("/usr"), Path("/usr/local"), Path("/opt/homebrew")]
    try:
        candidates.append(Path.home() / ".local")
    except RuntimeError:
        pass
    return frozenset(path.resolve() for path in candidates)


def narrow_runtime_prefix(prefix: Path) -> tuple[Path, ...]:
    """Return Python runtime subdirectories when `prefix` is a shared host prefix."""
    resolved = prefix.resolve()
    if resolved not in shared_prefixes():
        return (prefix,)
    version = f"python{sys.version_info.major}.{sys.version_info.minor}"
    candidates: list[Path] = [
        prefix / "bin",
        prefix / "lib" / version,
        prefix / "lib64" / version,
        prefix / "include" / version,
    ]
    library = python_library_path()
    if library is not None and library.resolve().is_relative_to(resolved):
        candidates.append(library)
    for key in ("stdlib", "platstdlib", "purelib", "platlib"):
        configured = sysconfig.get_paths().get(key)
        if configured:
            candidate = Path(configured)
            if candidate.resolve().is_relative_to(resolved):
                candidates.append(candidate)
    return tuple(dict.fromkeys(path for path in candidates if path.exists()))


def readable_paths() -> tuple[Path, ...]:
    # uv can point the venv through a version alias absent from sys.base_prefix.
    # CPython exposes this path at runtime, but typeshed omits the private attribute.
    base_executable = sys._base_executable  # type: ignore[attr-defined]
    prefixes = (
        Path(sys.prefix),
        Path(sys.base_prefix),
        Path(base_executable).parent.parent,
    )
    runtime: list[Path] = []
    for prefix in prefixes:
        if prefix.exists():
            runtime.extend(narrow_runtime_prefix(prefix))
    runtime.append(Path(__file__).parent.parent)
    system: tuple[str, ...] = ("/System", "/usr/lib", "/usr/share")
    if sys.platform == "linux":
        system = ("/usr/lib", "/usr/lib64", "/lib", "/lib64")
    return tuple(
        dict.fromkeys(path for path in (*runtime, *(Path(s) for s in system)) if path.exists())
    )


def python_library_path() -> Path | None:
    """Return the interpreter library directory needed before Python can start."""
    configured = sysconfig.get_config_var("LIBDIR")
    if not isinstance(configured, str):
        return None
    path = Path(configured)
    return path if path.is_absolute() and path.is_dir() else None


def validate_key_path(key_file: Path | None, readable: tuple[Path, ...]):
    if key_file is not None and any(
        key_file.resolve().is_relative_to(path.resolve()) for path in readable
    ):
        raise ValueError("signing keys must stay outside strategy-readable runtime directories")


def worker_command(*, key_file: Path | None = None) -> list[str]:
    readable = readable_paths()
    validate_key_path(key_file, readable)
    if sys.platform == "linux":
        return linux_command(readable)
    if sys.platform == "darwin" and Path("/usr/bin/sandbox-exec").exists():
        return macos_command(readable)
    raise RuntimeError("strategy execution requires macOS sandbox-exec or Linux bubblewrap")


def linux_command(readable: tuple[Path, ...]) -> list[str]:
    executable = shutil.which("bwrap", path="/usr/bin:/bin")
    if executable is None:
        raise RuntimeError("Linux strategy execution requires bubblewrap (bwrap)")
    command = [
        executable,
        "--unshare-all",
        "--unshare-user",
        "--die-with-parent",
        "--new-session",
        "--cap-drop",
        "ALL",
        "--clearenv",
    ]
    library = python_library_path()
    if library is not None:
        # The official Python images resolve libpython through the host loader cache.
        # The sandbox intentionally excludes /etc, so give the cleared child the
        # interpreter's configured library directory explicitly.
        command.extend(("--setenv", "LD_LIBRARY_PATH", str(library)))
    command.extend(
        [
            "--setenv",
            "PATH",
            "/usr/bin:/bin",
            "--setenv",
            "PYTHONNOUSERSITE",
            "1",
            "--setenv",
            "PYTHONDONTWRITEBYTECODE",
            "1",
            *(
                item
                for name, value in SINGLE_THREADED.items()
                for item in ("--setenv", name, value)
            ),
            "--chdir",
            "/",
        ]
    )
    for path in readable:
        command.extend(("--ro-bind", str(path), str(path)))
    # Only these devices are exposed; host /dev, /proc and /run stay absent.
    for name in ("null", "urandom", "random"):
        command.extend(("--dev-bind", f"/dev/{name}", f"/dev/{name}"))
    return [*command, "--remount-ro", "/", "--", sys.executable]


def macos_ancestors(paths: tuple[Path, ...]) -> tuple[Path, ...]:
    ancestors: set[Path] = set()
    for path in paths:
        for parent in path.parents:
            if parent != Path("/"):
                ancestors.add(parent)
    return tuple(sorted(ancestors))


def macos_command(readable: tuple[Path, ...]) -> list[str]:
    resolved = tuple(dict.fromkeys(Path(path).resolve() for path in readable))
    read_rules = " ".join("(subpath " + json.dumps(str(path)) + ")" for path in resolved)
    ancestor_rules = " ".join(
        "(literal " + json.dumps(str(path)) + ")" for path in macos_ancestors(resolved)
    )
    metadata_rules = " ".join(part for part in (read_rules, ancestor_rules) if part)
    executable = json.dumps(str(Path(sys.executable).resolve()))
    policy = f"""(version 1)
(deny default)
(allow process-exec (literal {executable}))
(allow file-read-metadata {metadata_rules} (literal "/")
    (literal "/dev") (literal "/dev/null") (literal "/dev/urandom") (literal "/dev/random"))
(allow file-read* {read_rules} (literal "/")
    (literal "/dev/null") (literal "/dev/urandom") (literal "/dev/random"))
(allow file-write-data (literal "/dev/null"))
(allow sysctl-read)
"""
    return ["/usr/bin/sandbox-exec", "-p", policy, sys.executable]
