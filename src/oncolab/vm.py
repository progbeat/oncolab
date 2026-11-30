"""The local launcher owns release; neither SSH nor remote setup owns the VM."""
import json
import re
import subprocess as sp
from importlib.resources import files
from signal import SIGINT, SIG_IGN, signal

from .allocation import AllocationError, colab_python, write_diagnostic
from .diagnostics import outcome
from .progress import run_step


class VMSession:
    def __init__(self, store, terminal, color):
        self.store, self.terminal, self.color = store, terminal, color
        self.record = None
        self.unconfirmed = False

    def __enter__(self):
        return self

    def capture(self):
        # Snapshot before handing the file to colab ssh, which can update it.
        try:
            state = json.loads(self.store.read_text())
            record, = state.values()
            endpoint, grant = record["endpoint"], record.get("_release_grant")
            if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", endpoint):
                self.record = (endpoint, grant)
        except (OSError, ValueError, AttributeError, KeyError, TypeError):
            pass

    def __exit__(self, *_):
        previous = signal(SIGINT, SIG_IGN)
        try:
            if self.record is None:
                self.capture()  # SIGINT can race the allocator's atomic handoff.
            if self.record is None:
                return
            endpoint, grant = self.record
            self.unconfirmed = True
            if isinstance(grant, str) and re.fullmatch(r"[0-9a-f]{64}", grant):
                script = str(files("oncolab").joinpath("allocation_worker.py"))
                try:
                    result = run_step("Releasing Colab VM…", lambda: sp.run(
                        [*colab_python(), "-I", script, "--stop", endpoint], input=grant.encode(),
                        stdout=sp.DEVNULL, stderr=sp.DEVNULL, timeout=14,
                    ), self.terminal, self.color, timed=False)
                    self.unconfirmed = result.returncode != 0
                except (AllocationError, OSError, sp.TimeoutExpired):
                    pass
            if self.unconfirmed:
                write_diagnostic(outcome("VM release unconfirmed",
                                         f"Could not verify that VM {endpoint!r} stopped.", color=self.color))
        finally:
            signal(SIGINT, previous)
