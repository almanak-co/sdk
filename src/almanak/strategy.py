"""A strategy's author sources, captured as part of a durable deployment.

`source` is strategy.py. `modules` holds the sibling modules it may import (today only
`parameters.py`, the shared typed parameter model); they run with the strategy, so they
are part of `sha256`, the source hash permissions bind to. `dashboard` is dashboard.py:
display only, read and run only to build the dashboard, so it stays outside `sha256` and
does not make two definitions of the same strategy unequal.
"""

import ast
import errno
import hashlib
import json
import os
import stat
import sys
import types
from pathlib import Path

from pydantic import Field

from almanak.models import Model
from almanak.worker_policy import MAX_BYTES

# Sibling author modules a strategy or dashboard may import, by module name.
AUTHOR_MODULES = ("parameters",)
DASHBOARD_FILE = "dashboard.py"


def reject_symlink_components(path: Path, *, root: Path | None = None) -> None:
    """Refuse a symbolic link at the target or any workspace-relative parent component."""
    target = Path(path)
    if target.is_symlink():
        raise ValueError(f"author source must not be a symbolic link: {target.name}")
    if root is not None:
        abs_root = Path(os.path.abspath(root))
        abs_target = Path(os.path.abspath(target))
        if abs_target.is_relative_to(abs_root):
            cursor = abs_root
            for part in abs_target.relative_to(abs_root).parts:
                cursor = cursor / part
                if cursor.is_symlink():
                    raise ValueError(
                        f"author source must not traverse a symbolic link: {target.name}"
                    )
            return
    if not target.is_absolute():
        cursor = Path()
        for part in target.parts:
            cursor = cursor / part
            if part not in (".", "..") and cursor.is_symlink():
                raise ValueError(f"author source must not traverse a symbolic link: {target.name}")
    elif target.parent.is_symlink():
        raise ValueError(f"author source must not traverse a symbolic link: {target.name}")


def _open_under_root(abs_root: Path, relative: Path, flags: int) -> int:
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    parent_fd = os.open(abs_root, dir_flags)
    try:
        for part in relative.parts[:-1]:
            next_fd = os.open(part, dir_flags | os.O_NOFOLLOW, dir_fd=parent_fd)
            os.close(parent_fd)
            parent_fd = next_fd
        return os.open(relative.parts[-1], flags, dir_fd=parent_fd)
    finally:
        os.close(parent_fd)


def read_author_file(path: Path, *, root: Path | None = None) -> str:
    """Read an author source file without following symlinks or exceeding the worker byte cap."""
    target = Path(path)
    reject_symlink_components(target, root=root)
    flags = os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_NONBLOCK", 0)
    try:
        if root is not None:
            abs_root = Path(os.path.abspath(root))
            abs_target = Path(os.path.abspath(target))
            if abs_target.is_relative_to(abs_root) and abs_target != abs_root:
                fd = _open_under_root(abs_root, abs_target.relative_to(abs_root), flags)
            else:
                fd = os.open(target, flags)
        else:
            fd = os.open(target, flags)
    except OSError as error:
        if error.errno == errno.ELOOP:
            raise ValueError(f"author source must not be a symbolic link: {target.name}") from None
        raise
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"author source must be a regular file: {target.name}")
        if info.st_size > MAX_BYTES:
            raise ValueError(f"author source exceeds {MAX_BYTES} bytes: {target.name}")
        chunks: list[bytes] = []
        total = 0
        while total <= MAX_BYTES:
            chunk = os.read(fd, min(65536, MAX_BYTES + 1 - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
    finally:
        os.close(fd)
    if total > MAX_BYTES:
        raise ValueError(f"author source exceeds {MAX_BYTES} bytes: {target.name}")
    if root is not None and not target.resolve().is_relative_to(Path(root).resolve()):
        raise ValueError(f"author source escapes its workspace directory: {target.name}")
    return b"".join(chunks).decode("utf-8")


def defines(source: str, name: str) -> bool:
    """Whether `source` binds `name` at its top level (a def, class or assignment)."""
    for node in ast.parse(source).body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if node.name == name:
                return True
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and t.id == name for t in targets):
                return True
    return False


class StrategyDefinition(Model):
    filename: str
    source: str
    modules: dict[str, str] = Field(default={}, exclude_if=lambda value: not value)
    dashboard: str | None = Field(default=None, exclude_if=lambda value: value is None)

    @classmethod
    def read(cls, path: Path) -> "StrategyDefinition":
        path = Path(path)
        source = read_author_file(path)
        compile(source, str(path), "exec")
        modules, dashboard = siblings(path.parent)
        if dashboard is not None and defines(source, "dashboard"):
            raise ValueError(
                f"both {DASHBOARD_FILE} and {path.name} define dashboard(context); keep it in "
                f"{DASHBOARD_FILE} and remove the hook from {path.name}"
            )
        return cls(filename=path.name, source=source, modules=modules, dashboard=dashboard)

    @property
    def sha256(self) -> str:
        if not self.modules:
            return hashlib.sha256(self.source.encode()).hexdigest()
        identity = {"source": self.source, "modules": dict(sorted(self.modules.items()))}
        return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()

    def __eq__(self, other):
        # The dashboard is display only: editing it does not change the strategy.
        if not isinstance(other, StrategyDefinition):
            return NotImplemented
        return (self.filename, self.source, self.modules) == (
            other.filename,
            other.source,
            other.modules,
        )

    def __hash__(self):
        return hash((self.filename, self.source, tuple(sorted(self.modules.items()))))


def siblings(root: Path) -> tuple[dict[str, str], str | None]:
    modules = {}
    for name in AUTHOR_MODULES:
        file = Path(root) / f"{name}.py"
        if file.is_symlink() or file.exists():
            text = read_author_file(file, root=root)
            compile(text, str(file), "exec")
            modules[name] = text
    file = Path(root) / DASHBOARD_FILE
    dashboard = None
    if file.is_symlink() or file.exists():
        dashboard = read_author_file(file, root=root)
        compile(dashboard, str(file), "exec")
    return modules, dashboard


def install_modules(definition: StrategyDefinition) -> dict[str, types.ModuleType]:
    """Load the sibling author modules from their captured sources, inside the sandbox.

    The sandbox cannot read the workspace, so `import parameters` resolves to the module
    built here from the definition, never to a file.
    """
    import linecache

    installed = {}
    for name, text in definition.modules.items():
        if name not in AUTHOR_MODULES:
            raise ValueError(f"unknown author module {name!r}")
        filename = f"{name}.py"
        linecache.cache[filename] = (len(text), None, text.splitlines(keepends=True), filename)
        module = types.ModuleType(name)
        module.__file__ = filename
        sys.modules[name] = module
        exec(compile(text, filename, "exec"), module.__dict__)
        installed[name] = module
    return installed


def dashboard_namespace(definition: StrategyDefinition) -> dict:
    """The namespace a dashboard hook runs in: dashboard.py alone when the workspace has
    one, else strategy.py (whose `dashboard` hook is the fallback)."""
    import linecache

    modules = install_modules(definition)
    filename, source = (
        (DASHBOARD_FILE, definition.dashboard)
        if definition.dashboard is not None
        else (definition.filename, definition.source)
    )
    linecache.cache[filename] = (len(source), None, source.splitlines(keepends=True), filename)
    namespace = {"__name__": "__dashboard__", "__file__": filename, "__author_modules__": modules}
    exec(compile(source, filename, "exec"), namespace)
    return namespace


class DecisionRequest[Context](Model):
    strategy: StrategyDefinition
    context: Context


class ValidationRequest[Config](Model):
    strategy: StrategyDefinition
    config: Config


class OutcomeRequest[Context](Model):
    strategy: StrategyDefinition
    context: Context


class EventRequest[Context](Model):
    strategy: StrategyDefinition
    context: Context


class EconomicDecisionRequest[Context](DecisionRequest[Context]):
    pass


class EconomicOutcomeRequest[Context](OutcomeRequest[Context]):
    pass


class EconomicValidationRequest[Config](ValidationRequest[Config]):
    pass


class DataDependencyRequest[Config](Model):
    strategy: StrategyDefinition
    config: Config


class EconomicDataDependencyRequest[Config](DataDependencyRequest[Config]):
    pass
