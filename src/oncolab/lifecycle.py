"""Local decisions about an allocated VM; the SSH runner never owns them."""

from dataclasses import dataclass
from enum import Enum, auto
import socket
from contextlib import suppress
from threading import Event, Lock


class Phase(Enum):
    SETUP = auto()
    SETUP_CANCELLED = auto()
    COMMAND_POSSIBLE = auto()
    STOP_SAFE = auto()


class Action(Enum):
    RETRY_SSH = auto()
    STOP = auto()
    RETAIN = auto()


@dataclass(frozen=True)
class Teardown:
    command_exited: bool
    hooks_finished: bool
    writes_confirmed: bool

    @property
    def complete(self):
        return self.command_exited and self.hooks_finished and self.writes_confirmed


class SessionLifecycle:
    """One launch grant per VM. Lost replies may not reverse a transition."""

    def __init__(self):
        self._phase = Phase.SETUP
        self._lock = Lock()

    @property
    def phase(self):
        return self._phase

    def grant(self, send):
        with self._lock:
            if self._phase is Phase.SETUP_CANCELLED:
                return False
            if self._phase is not Phase.SETUP:
                raise RuntimeError("the command grant cannot be replayed")
            # A failed write can still have delivered a complete grant.
            self._phase = Phase.COMMAND_POSSIBLE
        send()
        return True

    def cancel_setup(self):
        """Seal the admission gate without waiting for I/O."""
        with self._lock:
            if self._phase is Phase.SETUP:
                self._phase = Phase.SETUP_CANCELLED

    def record_teardown(self, result):
        with self._lock:
            if self._phase is Phase.COMMAND_POSSIBLE and result.complete:
                self._phase = Phase.STOP_SAFE

    def record_not_started(self):
        """The runner proved exec failed; still do not issue a second grant."""
        with self._lock:
            if self._phase is Phase.COMMAND_POSSIBLE:
                self._phase = Phase.STOP_SAFE

    def decide(self, *, retryable=False, previous_setup_gone=False, cancelled=False):
        if self._phase is Phase.COMMAND_POSSIBLE:
            return Action.RETAIN
        if self._phase is Phase.SETUP and retryable and previous_setup_gone and not cancelled:
            return Action.RETRY_SSH
        return Action.STOP


class LifecycleSocket:
    """Adapter for a launch with one SSH exec whose stdin belongs to the user."""

    def __init__(self, path):
        self.path = path
        self.closed = Event()
        self.peer_lock = Lock()
        self.peer = None
        self.listener = None

    def __enter__(self):
        self.listener = socket.socket(socket.AF_UNIX)
        try:
            self.listener.bind(self.path)
            self.listener.listen(1)
            self.listener.settimeout(.2)
        except BaseException:
            self.listener.close()
            raise
        return self

    def __exit__(self, *_):
        self.closed.set()
        with self.peer_lock:
            if self.peer is not None:
                with suppress(OSError):
                    self.peer.shutdown(socket.SHUT_RDWR)
        self.listener.close()

    def serve(self, exchange):
        while not self.closed.is_set():
            try:
                peer, _ = self.listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            with peer:
                with self.peer_lock:
                    if self.closed.is_set():
                        return
                    self.peer = peer
                try:
                    # Socket makefiles are separate: writing a grant cannot
                    # discard bytes already buffered by the reader.
                    with peer.makefile("rb") as reader, peer.makefile("wb") as writer:
                        exchange(reader, writer)
                except OSError:
                    return
                finally:
                    with self.peer_lock:
                        self.peer = None
                return
