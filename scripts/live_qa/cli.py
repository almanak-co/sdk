"""Run `almanak` as a user would: one process per command, no provider key in its environment."""

import json
import os
import shlex
import signal
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

# Removed from the child environment, so a command that passes did so without a
# provider key and without the session read gateway.
WITHHELD = ("ALCHEMY_API_KEY", "ALMANAK_AX_GATEWAY_URL", "ALMANAK_AX_GATEWAY_AUTH_FILE")

READ_TIMEOUT_SECONDS = 180


@dataclass(frozen=True)
class Invocation:
    """What one command printed. `timed_out` commands have no exit status."""

    arguments: tuple[str, ...]
    exit_code: int | None
    stdout: str
    stderr: str
    timed_out: bool = False
    # The signal that stopped this process while the command ran, which the command
    # was then sent; it ended on its own and this is everything it printed.
    stopped_by: str | None = None

    @property
    def command(self) -> str:
        return shlex.join(self.arguments)

    def output(self) -> dict[str, Any] | None:
        """The single JSON document a successful command prints on standard output."""
        return parsed(self.stdout)

    def refusal(self) -> dict[str, Any] | None:
        """The last JSON line with `error` on standard error; event lines are skipped."""
        for line in reversed(self.stderr.splitlines()):
            document = parsed(line)
            if document is not None and "error" in document:
                return document
        return None

    def event(self, name: str) -> dict[str, Any] | None:
        """The last JSON line on standard error whose `event` is `name`."""
        for line in reversed(self.stderr.splitlines()):
            document = parsed(line)
            if document is not None and document.get("event") == name:
                return document
        return None


class Terminated(SystemExit):
    """SIGTERM or SIGHUP, raised by the handler the write check installs."""

    def __init__(self, signum: int):
        super().__init__(128 + signum)
        self.signum = signum


class CommandStopped(BaseException):
    """A signal stopped this process while a command ran. The command was sent the same
    signal and waited for, so `invocation` holds all it printed; `error` is the signal's
    exception, to raise once the invocation is recorded."""

    def __init__(self, invocation: Invocation, error: BaseException):
        super().__init__(invocation.command)
        self.invocation = invocation
        self.error = error


def parsed(text: str) -> dict[str, Any] | None:
    try:
        document = json.loads(text)
    except ValueError:
        return None
    return document if isinstance(document, dict) else None


def default_command() -> tuple[str, ...]:
    """The `almanak` installed beside this interpreter: the checkout under test."""
    return (str(Path(sys.executable).with_name("almanak")),)


def child_environment(environment: Mapping[str, str]) -> dict[str, str]:
    return {name: value for name, value in environment.items() if name not in WITHHELD}


class Run(Protocol):
    def __call__(
        self, arguments: Sequence[str], timeout: float | None = READ_TIMEOUT_SECONDS
    ) -> Invocation: ...


def signal_of(error: BaseException) -> signal.Signals:
    if isinstance(error, Terminated):
        return signal.Signals(error.signum)
    return signal.SIGINT


def run_to_end(full: tuple[str, ...], cwd: Path) -> Invocation:
    """Run a command with no time limit and wait for it, whatever stops this process.

    `subprocess.run` answers Ctrl-C by killing the child after a quarter second and
    dropping what it printed. An executing `almanak ax` must not be killed mid-step,
    and its standard error names the steps it sent. So a KeyboardInterrupt or a
    `Terminated` here sends the same signal to the child, which defers it to its next
    step boundary, and keeps reading until it ends; a further signal is forwarded too.
    `communicate` keeps what it read across an interrupted call, so nothing is lost.
    At a terminal the child is in the same process group and has the signal already;
    a second copy is harmless, since `almanak ax` only records it.
    """
    process = subprocess.Popen(
        full,
        cwd=cwd,
        env=child_environment(os.environ),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    stopped: BaseException | None = None
    while True:
        try:
            stdout, stderr = process.communicate()
            break
        except (KeyboardInterrupt, Terminated) as error:
            stopped = stopped or error
            process.send_signal(signal_of(error))
    if stopped is None:
        return Invocation(full, process.returncode, stdout, stderr)
    name = signal_of(stopped).name
    invocation = Invocation(full, process.returncode, stdout, stderr, stopped_by=name)
    raise CommandStopped(invocation, stopped)


def runner(command: Sequence[str], cwd: Path) -> Run:
    """A callable that runs `<command> <arguments>` in `cwd` and captures both streams.

    With a timeout the command is killed when it expires, and on Ctrl-C as
    `subprocess.run` does; without one it runs to its end (`run_to_end`).
    """

    def run(arguments: Sequence[str], timeout: float | None = READ_TIMEOUT_SECONDS) -> Invocation:
        full = (*command, *arguments)
        if timeout is None:
            return run_to_end(full, cwd)
        try:
            done = subprocess.run(
                full,
                cwd=cwd,
                env=child_environment(os.environ),
                capture_output=True,
                text=True,
                timeout=timeout,
                stdin=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired:
            return Invocation(full, None, "", "", timed_out=True)
        return Invocation(full, done.returncode, done.stdout, done.stderr)

    return run
