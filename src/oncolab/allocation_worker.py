"""Own Colab API operations in the installed Colab CLI's Python.

Authentication, allocation identity, HTTP retries, and confirmation of
release belong here. The caller decides when to release a handed-off VM;
this worker implements how, without inspecting SSH or running commands.
"""

import json
import math
import os
import re
import signal
import sys
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import urlsplit
from uuid import uuid4

# The worker is started with -I in the Colab CLI interpreter.
if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from oncolab.diagnostics import outcome
from oncolab.duration import format_duration

ALLOCATION_FAILED = 10

API = "https://colab.research.google.com/tun/m"
LOGIN = "No usable Colab credentials. Run 'colab sessions' in a terminal to sign in."


# The worker runs as a standalone script in the Colab CLI environment.
# Use fixed exit codes, not its stderr, to transport release diagnostics.
# Leave 1 and 2 for interpreter and unhandled failures.
STOP_INVALID, STOP_AUTH, STOP_LOOKUP, STOP_NOT_VISIBLE, STOP_UNCONFIRMED = range(20, 25)
STOP_DETAILS = {
    STOP_INVALID: "Invalid release request",
    STOP_AUTH: "Could not load Colab credentials",
    STOP_LOOKUP: "Could not look up the VM under the current Colab account",
    STOP_NOT_VISIBLE: "Stop not attempted: VM is not visible under the current Colab account",
    STOP_UNCONFIRMED: "The release request or verification did not confirm that the VM stopped",
}


class Failure(Exception):
    def __init__(self, message, *, retry=False, delay=0, uncertain=False, detail=None, retry_after_hint=False,
                 refresh_before_stop=False):
        super().__init__(message)
        self.retry = retry
        self.delay = delay
        self.uncertain = uncertain
        self.detail = detail or message
        self.retry_after_hint = retry_after_hint
        self.refresh_before_stop = refresh_before_stop


def emit(**event):
    try:
        # Use unbuffered writes so a closed pipe cannot derail VM cleanup.
        os.write(sys.stdout.fileno(), (json.dumps(event) + "\n").encode())
    except OSError:
        pass


def retry_after(value):
    if value.isascii() and value.isdigit():
        return int(value) if len(value) <= 12 else math.inf
    try:
        return max(0, math.ceil(parsedate_to_datetime(value).timestamp() - datetime.now().timestamp()))
    except (TypeError, ValueError, OverflowError):
        return 0


def connect():
    try:
        from colab_cli import auth
        from google.auth.exceptions import RefreshError, TransportError
        from google.auth.transport.requests import AuthorizedSession
    except ImportError:
        raise Failure("Cannot load Colab CLI authentication. Install or update 'google-colab-cli' with uv.") from None

    return credential_session(auth, AuthorizedSession, RefreshError, TransportError)


def identity_unavailable():
    return Failure("Colab sign-in service is temporarily unavailable", retry=True,
                   detail="sign-in service unavailable")


def credential_session(auth, authorized_session, refresh_error=(), transport_error=()):
    temporary_failure = False

    def need_login(*args, **kwargs):
        raise identity_unavailable() if temporary_failure else Failure(LOGIN)

    # Colab catches failures refreshing expired cached credentials before
    # calling its login flow. Preserve a transient failure, without asking
    # for input or rewriting its credential/keyring implementation.
    credential_type = getattr(auth, "Credentials", None)
    refresh = getattr(credential_type, "refresh", None)

    def observe_refresh(credentials, request):
        nonlocal temporary_failure
        try:
            return refresh(credentials, request)
        except refresh_error as exc:
            temporary_failure = exc.retryable
            raise
        except transport_error:
            temporary_failure = True
            raise

    original = auth._run_remote_flow
    auth._run_remote_flow = need_login
    if refresh is not None:
        credential_type.refresh = observe_refresh
    try:
        session = auth.get_credentials()
        # Lookup GETs can refresh and resend authentication just as colab
        # does. A write must never be implicitly replayed by the library.
        return session, authorized_session(session.credentials, max_refresh_attempts=0)
    finally:
        auth._run_remote_flow = original
        if refresh is not None:
            credential_type.refresh = refresh


class Allocation:
    def __init__(self, session, accelerator, variant, high_mem, request_timeout=120, *,
                 write_session=None, authenticate=None):
        self.session = session
        self.authenticate = authenticate
        self.write_session = session if write_session is None else write_session
        self.request_timeout = request_timeout
        self.params = {"nbh": str(uuid4()).replace("-", "_").ljust(44, "."),
                       "variant": variant, "accelerator": accelerator}
        if high_mem and accelerator not in {"L4", "V5E1", "V6E1"}:
            self.params["shape"] = "hm"
        self.target = "CPU" if variant == "DEFAULT" else accelerator
        if self.params.get("shape") == "hm":
            self.target += " High-RAM"
        self.endpoint = None
        self.uncertain = False
        self.reconcile_after = 0

    def request(self, method, path, *, params=None, token=None, timeout=None):
        from google.auth.exceptions import RefreshError, TransportError
        from requests.exceptions import (ChunkedEncodingError, ConnectTimeout, ConnectionError,
                                         ContentDecodingError, ProxyError, SSLError, Timeout)
        from urllib3.exceptions import MaxRetryError, NewConnectionError, ProxyError as UrllibProxyError, ReadTimeoutError

        timeout = self.request_timeout if timeout is None else timeout
        headers = {"Accept": "application/json", "X-Colab-Client-Agent": "colab-cli"}
        if token:
            headers["X-Goog-Colab-Token"] = token
        try:
            transport = self.write_session if method == "POST" else self.session
            response = transport.request(method, API + path, params={"authuser": "0", **(params or {})}, headers=headers,
                                            timeout=(min(4, timeout), timeout), max_allowed_time=timeout,
                                            allow_redirects=False)
        except RefreshError as exc:
            # Automatic after-response refresh is disabled for POST. A
            # credential failure here happened before the write was sent.
            raise (identity_unavailable() if exc.retryable else Failure(LOGIN)) from None
        except TransportError:
            raise Failure("Could not reach Google Colab", retry=True, detail="network error") from None
        except ConnectTimeout:
            raise Failure("Colab connection timed out", retry=True, detail="connection timed out") from None
        except SSLError:
            raise Failure("Could not establish secure TLS with Colab; check the trusted certificates.",
                          uncertain=method == "POST") from None
        except (Timeout, ConnectionError, ChunkedEncodingError, ContentDecodingError) as exc:
            if isinstance(exc, ProxyError) and "407" in str(exc):
                raise Failure("Your network proxy requires authentication; check its configuration.") from None
            cause = exc.args[0] if exc.args else None
            if isinstance(cause, MaxRetryError):
                cause = cause.reason
            if isinstance(cause, UrllibProxyError):
                cause = cause.original_error
            timed_out = isinstance(exc, Timeout) or isinstance(cause, ReadTimeoutError)
            raise Failure("Colab request timed out" if timed_out else "Could not reach Google Colab",
                          retry=True, uncertain=method == "POST" and not isinstance(cause, NewConnectionError),
                          detail="request timed out" if timed_out else "network error") from None
        code = response.status_code
        if not 200 <= code < 300:
            reason = {400: "invalid request or accelerator not available to this account",
                      401: LOGIN, 403: "Access denied; check the signed-in account",
                      412: "Allocation refused (session, usage or capacity limit)",
                      429: "Colab is rate limiting requests", 502: "Colab gateway error",
                      503: "Colab service unavailable", 504: "Colab gateway timed out"}.get(code, "unexpected response")
            if code == 400 and path == "/assign" and self.params["variant"] != "DEFAULT":
                reason = f"Colab rejected {self.params['accelerator']}; try another accelerator or omit --gpu/--tpu"
            retry_details = {500: "500 server error", 502: "502 gateway error", 503: "503 unavailable", 504: "504 gateway timeout"}
            delay = retry_after(response.headers.get("Retry-After", ""))
            if path == "/assign" and delay and (code in retry_details or code == 429):
                self.reconcile_after = max(self.reconcile_after, monotonic() + delay)
            if not math.isfinite(delay):
                raise Failure(f"HTTP {code}: {reason}; server holdoff is too large to schedule",
                              uncertain=method == "POST" and code >= 500)
            show_holdoff = code == 429 or delay > 120
            if show_holdoff and not delay:
                reason += "; wait before trying again"
            # Respect a long server holdoff without making a normal command
            # wait for hours, and never start another request before it ends.
            # An explicit throttling response refuses this stop; it is not
            # an ambiguous write failure. Retry only inside the release deadline.
            release_request = path == "/assignments" or path.startswith("/unassign/")
            reconciling = method == "GET" and path == "/assign" and self.uncertain
            can_retry = code in retry_details or (code == 429 and (release_request or reconciling))
            raise Failure(f"HTTP {code}: {reason}", retry=can_retry,
                          delay=delay, retry_after_hint=show_holdoff and bool(delay),
                          uncertain=method == "POST" and code >= 500, detail=retry_details.get(code),
                          refresh_before_stop=code == 401 and method == "POST" and path.startswith("/unassign/"))
        raw = response.text.removeprefix(")]}'\n")
        try:
            data = json.loads(raw) if raw.strip() else {}
            if not isinstance(data, dict):
                raise ValueError
        except ValueError:
            raise Failure("Google Colab returned an unexpected response",
                          uncertain=method == "POST") from None
        return data

    def lookup(self, timeout=None):
        data = self.request("GET", "/assign", params=self.params, timeout=timeout)
        endpoint = data.get("endpoint")
        if endpoint is not None:
            if not isinstance(endpoint, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", endpoint):
                raise Failure("Google Colab returned an invalid VM ID")
            self.endpoint = endpoint
        return data

    def attempt(self):
        # Always reconcile against the same allocation ID before another POST.
        data = self.lookup()
        if self.endpoint:
            return data
        token = data.get("token")
        if not isinstance(token, str) or not token:
            raise Failure("Google Colab did not return an allocation token")
        # A fresh token authorizes another POST for this same notebook.
        previously_uncertain = self.uncertain
        self.uncertain = True
        try:
            data = self.request("POST", "/assign", params=self.params, token=token)
        except Failure as exc:
            self.uncertain = previously_uncertain or exc.uncertain
            raise
        endpoint = data.get("endpoint")
        if not isinstance(endpoint, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", endpoint):
            raise Failure("Google Colab did not return a usable VM ID")
        self.endpoint = endpoint
        return data

    def run(self, attempts, backoff=1):
        number = 0
        while True:
            number += 1
            count = f"{number}/{attempts}" if attempts else str(number)
            prefix = f"{self.target} · attempt {count}"
            try:
                if self.authenticate is not None:
                    emit(label="Checking Colab sign-in…", detail=f"attempt {count}")
                    self.session, self.write_session = self.authenticate()
                    self.authenticate = None
                emit(label="Creating Colab VM…", prefix=prefix)
                return self.attempt()
            except Failure as exc:
                if not exc.retry or (attempts and (number >= attempts or exc.delay > 120)):
                    raise
                delay = max(exc.delay, min(120, backoff * 2 ** min(number - 1, 16)))
                if not delay:
                    continue
                emit(label="Waiting to retry…", prefix=prefix, detail=exc.detail, deadline=monotonic() + delay)
                # Keep each platform sleep well within its system time range.
                while delay > 3600:
                    sleep(3600)
                    delay -= 3600
                sleep(delay)

    def cleanup(self):
        if not self.endpoint and not self.uncertain:
            return
        emit(label="Checking Colab VM…", detail="checking whether allocation completed")
        if self.endpoint:
            return self.stop(self.endpoint)
        # Reconcile only part of the deadline, reserving the rest for
        # stopping an exact VM and checking release.
        deadline = monotonic() + 10
        while (remaining := deadline - 5.5 - monotonic()) > 0:
            holdoff = self.reconcile_after - monotonic()
            if holdoff >= remaining:
                break
            if holdoff > 0:
                sleep(holdoff)
                continue
            try:
                self.lookup(timeout=min(1.5, remaining))
            except Failure:
                pass
            if self.endpoint:
                break
            sleep(max(0, min(.45, deadline - 5.5 - monotonic())))
        if not self.endpoint:
            return "Colab did not confirm a VM ID; no identified VM could be stopped."
        self.stop(self.endpoint, timeout=max(0, deadline - monotonic()))

    def assignments(self, *, timeout):
        rows = self.request("GET", "/assignments", timeout=timeout).get("assignments")
        if not isinstance(rows, list) or any(not isinstance(row, dict) or
                not valid_endpoint(row.get("endpoint")) for row in rows):
            raise Failure("Google Colab returned an invalid assignment list")
        return {row["endpoint"] for row in rows}

    def refresh_credentials(self, timeout):
        from google.auth.exceptions import RefreshError, TransportError
        from google.auth.transport.requests import Request
        from requests import Session

        deadline = monotonic() + timeout
        with Session() as session:
            transport = Request(session)

            def request(url, method="GET", body=None, headers=None, timeout=120, **kwargs):
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TransportError("Colab credential refresh deadline elapsed")
                return transport(url, method, body, headers, min(timeout, remaining), **kwargs)

            try:
                # The read and write sessions share this credential object.
                # Never reopen the login flow or select a different account.
                self.session.credentials.refresh(request)
            except (RefreshError, TransportError):
                return False
        return True

    def stop(self, endpoint, *, timeout=10):
        """Request release, then confirm this exact endpoint is absent."""
        deadline = monotonic() + timeout
        path = "/unassign/" + endpoint
        holdoff = 0
        # Retry only when the stop was not sent or explicitly rejected.
        # After an ambiguous POST, only verify the result.
        for attempt in range(2):
            if (remaining := deadline - monotonic()) <= 0:
                break
            try:
                token = self.request("GET", path, timeout=min(3, remaining * .4)).get("token")
                if isinstance(token, str) and token and (remaining := deadline - monotonic()) > 0:
                    self.request("POST", path, token=token, timeout=min(3, remaining * .65))
            except Failure as exc:
                if (attempt or exc.uncertain or not (exc.retry or exc.refresh_before_stop)
                        or exc.delay + 2 >= deadline - monotonic()):
                    holdoff = exc.delay
                    break
                if exc.refresh_before_stop:
                    if exc.delay:
                        sleep(exc.delay)
                    remaining = deadline - monotonic()
                    if remaining <= 0 or not self.refresh_credentials(min(3, remaining * .4)):
                        break
                else:
                    sleep(max(.25, exc.delay))
            else:
                break
        while (remaining := deadline - monotonic()) > 0:
            if holdoff >= remaining:
                break
            if holdoff:
                sleep(holdoff)
                holdoff = 0
                continue
            delay = .35
            try:
                assignments = self.assignments(timeout=min(2, remaining))
            except Failure as exc:
                if not exc.retry:
                    raise
                delay = max(delay, exc.delay)
            else:
                if endpoint not in assignments:
                    return
            if delay >= deadline - monotonic():
                break
            sleep(delay)
        raise Failure("Could not confirm VM release")


def valid_endpoint(value):
    return isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value)


def release_grant(session):
    token = getattr(getattr(session, "credentials", None), "refresh_token", None)
    return sha256(token.encode()).hexdigest() if isinstance(token, str) and token else None


def save_session(store, name, result, allocation):
    info = result.get("runtimeProxyInfo")
    if not isinstance(info, dict):
        raise Failure("Google Colab did not return SSH connection details")
    url, token, duration = (info.get(k) for k in ("url", "token", "tokenExpiresInSeconds"))
    if isinstance(duration, str) and re.fullmatch(r"[0-9]{1,5}", duration):
        duration = int(duration)
    p = urlsplit(url) if isinstance(url, str) else None
    if (not p or p.scheme != "https" or not p.hostname or not p.hostname.endswith(".colab.dev")
            or p.username is not None or p.password is not None or not isinstance(token, str) or not token
            or type(duration) is not int or not 1 <= duration <= 86400):
        raise Failure("Google Colab returned invalid SSH connection details")
    state = dict(name=name, endpoint=allocation.endpoint, token=token, url=url,
                 token_expires_at=(datetime.now(timezone.utc) + timedelta(seconds=duration)).isoformat(),
                 _release_grant=release_grant(allocation.session),
                 variant=allocation.params["variant"], accelerator=allocation.params["accelerator"],
                 machine_shape="HIGH_RAM" if allocation.params.get("shape") == "hm" else "STANDARD")
    pending = Path(store).with_suffix(".tmp")
    with os.fdopen(os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
        json.dump({name: state}, out)
    pending.replace(store)


def retry_stop_preflight(check, deadline):
    while (remaining := deadline - monotonic()) > 0:
        try:
            return check(remaining)
        except Failure as exc:
            delay = max(.25, exc.delay)
            if not exc.retry or delay >= deadline - monotonic():
                raise
            sleep(delay)
    raise Failure("Colab release preflight timed out")


def stop_owned_vm(endpoint, grant):
    # Leave time to send the stop and confirm it within the parent's 14s
    # limit. Only these side-effect-free preflight checks can be retried here.
    started = monotonic()
    release_deadline = started + 13
    try:
        session, writer = retry_stop_preflight(lambda _: connect(), started + 3)
    except (Failure, OSError, json.JSONDecodeError, UnicodeDecodeError):
        return STOP_AUTH
    backend = Allocation(session, "NONE", "DEFAULT", False, write_session=writer)
    # With a changed or missing grant, require positive evidence that
    # this exact VM is visible to these credentials before stopping it.
    try:
        same_account = bool(grant) and release_grant(session) == grant
        if not same_account:
            # Authentication may finish late. Give ownership lookup its own
            # window, while reserving time for the stop and verification.
            now = monotonic()
            remaining = release_deadline - now
            if remaining <= 0:
                return STOP_LOOKUP
            # Keep the normal stop reserve when possible; if auth ran
            # long, still give lookup a bounded share of what remains.
            lookup_window = min(3, max(remaining - 5.5, remaining / 4))
            assignments = retry_stop_preflight(
                lambda budget: backend.assignments(timeout=min(2, budget)),
                now + lookup_window)
            if endpoint not in assignments:
                return STOP_NOT_VISIBLE
    except (Failure, OSError):
        return STOP_LOOKUP
    try:
        backend.stop(endpoint, timeout=min(10, max(0, release_deadline - monotonic())))
    except (Failure, OSError):
        return STOP_UNCONFIRMED
    return 0


def main(diagnostic=None):
    if len(sys.argv) == 3 and sys.argv[1] == "--stop":
        endpoint = sys.argv[2]
        grant = sys.stdin.read(65)
        if not valid_endpoint(endpoint) or (grant and not re.fullmatch(r"[0-9a-f]{64}", grant)):
            return STOP_INVALID
        return stop_owned_vm(endpoint, grant)
    store, name, accelerator, variant, high_mem, attempts, debug, timeout, backoff = sys.argv[1:10]
    use_color = sys.argv[10:] == ["1"]
    backend = None
    status = ALLOCATION_FAILED
    message = uncertain = None
    details = []
    def debug_error(exc):
        if debug == "1":
            from traceback import extract_tb
            details.append(type(exc).__name__)
            details.extend(f"  {Path(frame.filename).name}:{frame.lineno} in {frame.name}" for frame in extract_tb(exc.__traceback__))
    try:
        backend = Allocation(None, accelerator, variant, high_mem == "1", float(timeout), authenticate=connect)
        result = backend.run(int(attempts), float(backoff))
        save_session(store, name, result, backend)
        status = 0
    except KeyboardInterrupt:
        status = 130
    except Failure as exc:
        message = str(exc)
        if exc.retry_after_hint and 0 < exc.delay < math.inf:
            message += f"; retry after {format_duration(exc.delay, round_up=True)}"
        debug_error(exc)
    except Exception as exc:
        message = "Unexpected error while creating a Colab VM. Use --debug for details."
        debug_error(exc)
    finally:
        if backend and status and not Path(store).is_file():
            # Until handoff only this worker knows the allocation. Its parent
            # enforces the stop deadline even if Ctrl+C arrives during cleanup.
            previous = signal.signal(signal.SIGINT, signal.SIG_IGN)
            try:
                uncertain = backend.cleanup()
            except Exception as exc:
                uncertain = f"Could not verify release of VM {backend.endpoint!r}."
                debug_error(exc)
            finally:
                signal.signal(signal.SIGINT, previous)
        if message and uncertain:
            label, message = "VM creation unconfirmed", f"{message.rstrip('.')}. {uncertain}"
        elif uncertain:
            label, message = "VM status unconfirmed", uncertain
        else:
            label = "VM creation failed"
        if message:
            print(outcome(label, message, color=use_color, terminal=use_color), file=diagnostic or sys.stderr)
        for line in details:
            print(line, file=diagnostic or sys.stderr)
    return status


if __name__ == "__main__":
    # The Colab libraries can write arbitrary HTTP and credential diagnostics.
    # Only the worker's own user-facing messages belong on the CLI's stderr.
    with os.fdopen(os.dup(2), "w") as diagnostic, open(os.devnull, "wb") as quiet:
        os.dup2(quiet.fileno(), 2)
        sys.exit(main(diagnostic))
