"""Run with the installed Colab CLI's Python so OAuth stays in its environment."""
import json
import math
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from hashlib import sha256
from pathlib import Path
from signal import SIGINT, SIG_IGN, signal
from time import monotonic, sleep
from urllib.parse import urlsplit
from uuid import uuid4

API = "https://colab.research.google.com/tun/m"
LOGIN = "No usable Colab credentials. Run 'colab sessions' in a terminal to sign in."


class Failure(Exception):
    def __init__(self, message, *, retry=False, delay=0, uncertain=False, detail=None,
                 retry_after_hint=False, http_status=None):
        super().__init__(message)
        self.retry = retry
        self.delay = delay
        self.uncertain = uncertain
        self.detail = detail or message
        self.retry_after_hint = retry_after_hint
        self.http_status = http_status


def emit(**event):
    try:
        # Use unbuffered writes so a closed pipe cannot derail VM cleanup.
        os.write(sys.stdout.fileno(), (json.dumps(event) + "\n").encode())
    except OSError:
        pass


def valid_endpoint(endpoint):
    return isinstance(endpoint, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", endpoint) is not None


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
        from requests.exceptions import ConnectionError, Timeout
        from requests.utils import select_proxy
        from urllib3.exceptions import MaxRetryError, NewConnectionError
    except ImportError:
        raise Failure("Cannot load Colab CLI authentication. Install or update 'google-colab-cli' with uv.") from None

    class WriteSession(AuthorizedSession):
        def request(self, method, url, **kwargs):
            # Writes are serialized, and OAuth uses its own transport. The
            # auth deadline and the wire deadline can raise the same Timeout.
            self._post_dispatched = False
            try:
                return super().request(method, url, **kwargs)
            except Timeout:
                if method == "POST" and url == API + "/assign" and not self._post_dispatched:
                    raise Failure("Colab request timed out", retry=True, detail="time out") from None
                raise

        def send(self, request, **kwargs):
            if request.method == "POST":
                self._post_dispatched = True
            try:
                return super().send(request, **kwargs)
            except ConnectionError as exc:
                # With the default zero-retry adapter this exact wrapper is a
                # single failed direct connection, not an interrupted request.
                error = exc.args[0] if exc.args else None
                if (request.method == "POST" and request.url.partition("?")[0] == API + "/assign"
                        and type(exc) is ConnectionError and isinstance(error, MaxRetryError)
                        and isinstance(error.reason, NewConnectionError)
                        and not select_proxy(request.url, kwargs.get("proxies"))):
                    raise Failure("Could not reach Google Colab", retry=True, detail="network error") from None
                raise

    return credential_session(auth, WriteSession, RefreshError, TransportError)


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


def release_grant(session):
    # Bind a later list request to the OAuth grant used for allocation.
    # Store only a digest, never the refresh token.
    token = getattr(getattr(session, "credentials", None), "refresh_token", None)
    return sha256(token.encode()).hexdigest() if isinstance(token, str) and token else None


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
        from requests.exceptions import ChunkedEncodingError, ConnectionError, ConnectTimeout, ProxyError, SSLError, Timeout

        creating = method == "POST" and path == "/assign"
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
            # The write session disables response-triggered refresh. A refresh
            # error on create came from before_request, before the POST was sent.
            uncertain = method == "POST" and not creating
            if exc.retryable:
                failure = identity_unavailable()
                failure.uncertain = uncertain
                raise failure from None
            raise Failure(LOGIN, uncertain=uncertain) from None
        except (Timeout, ConnectionError, TransportError, ChunkedEncodingError) as exc:
            # AuthorizedSession uses requests for the Colab request itself;
            # Google Auth's TransportError wraps the credential transport.
            auth_transport = creating and isinstance(exc, TransportError)
            cause = exc.__cause__ if auth_transport else exc
            if isinstance(cause, SSLError):
                raise Failure("Could not establish secure TLS with Colab; check the trusted certificates.",
                              uncertain=method == "POST" and not auth_transport) from None
            if isinstance(cause, ProxyError) and "407" in str(cause):
                raise Failure("Your network proxy requires authentication; check its configuration.") from None
            message = "Colab request timed out" if isinstance(exc, Timeout) else "Could not reach Google Colab"
            # ConnectTimeout is raised before the POST reaches Colab.
            raise Failure(message, retry=True,
                          uncertain=method == "POST" and not auth_transport and not isinstance(exc, ConnectTimeout),
                          detail="time out" if isinstance(exc, Timeout) else "network error") from None
        code = response.status_code
        if not 200 <= code < 300:
            reason = {400: "invalid request or accelerator not available to this account",
                      401: LOGIN, 403: "Access denied; check the signed-in account",
                      412: "Colab refused to allocate a new VM (session, usage or capacity limit)",
                      429: "Colab is rate limiting requests", 502: "Colab gateway error",
                      503: "Colab service unavailable", 504: "Colab gateway timed out"}.get(code, "unexpected response")
            if code == 400 and path == "/assign" and self.params["variant"] != "DEFAULT":
                reason = f"Colab rejected {self.params['accelerator']}; try another accelerator or omit --gpu/--tpu"
            retry_details = {502: "502 gateway error", 503: "503 unavailable", 504: "504 gateway timeout"}
            if code == 500 and path in ("/assign", "/assignments"):
                reason = "Colab internal server error"
                retry_details[500] = "500 internal server error"
            delay = retry_after(response.headers.get("Retry-After", ""))
            if path == "/assign" and delay and (code in retry_details or code == 429):
                self.reconcile_after = max(self.reconcile_after, monotonic() + delay)
            if not math.isfinite(delay):
                raise Failure(f"HTTP {code}: {reason}; server holdoff is too large to schedule",
                              uncertain=method == "POST" and code >= 500, http_status=code)
            show_holdoff = code == 429 or delay > 120
            if show_holdoff and not delay:
                reason += "; wait before trying again"
            # Respect a long server holdoff without making a normal command
            # wait for hours, and never start another request before it ends.
            retry = code in retry_details or (code == 429 and method == "GET" and path == "/assignments")
            raise Failure(f"HTTP {code}: {reason}", retry=retry,
                          delay=delay, retry_after_hint=show_holdoff and bool(delay),
                          uncertain=method == "POST" and code >= 500, detail=retry_details.get(code),
                          http_status=code)
        raw = response.text.removeprefix(")]}'\n")
        try:
            data = json.loads(raw) if raw.strip() else {}
            if not isinstance(data, dict):
                raise ValueError
        except ValueError:
            message = "Google Colab returned an unexpected response"
            if not creating:
                raise Failure(message, uncertain=method == "POST") from None
        else:
            endpoint = data.get("endpoint")
            if not creating or valid_endpoint(endpoint):
                return data
            message = "Google Colab did not return a usable VM ID"
        delay = retry_after(response.headers.get("Retry-After", ""))
        if delay:
            self.reconcile_after = max(self.reconcile_after, monotonic() + delay)
        if not math.isfinite(delay):
            raise Failure(f"{message}; server holdoff is too large to schedule", uncertain=True)
        raise Failure(message, retry=True, uncertain=True, delay=delay, retry_after_hint=delay > 120)

    def lookup(self, timeout=None):
        data = self.request("GET", "/assign", params=self.params, timeout=timeout)
        endpoint = data.get("endpoint")
        if endpoint is not None:
            if not valid_endpoint(endpoint):
                raise Failure("Google Colab returned an invalid VM ID")
            self.endpoint = endpoint
        return data

    def attempt(self):
        # Keep polling the same allocation ID; a fresh token is not proof
        # that a previous ambiguous POST failed to create the VM.
        data = self.lookup()
        if self.endpoint:
            return data
        if self.uncertain:
            raise Failure("The previous VM allocation is still unconfirmed", retry=True,
                          detail="checking the previous allocation")
        token = data.get("token")
        if not isinstance(token, str) or not token:
            raise Failure("Google Colab did not return an allocation token")
        self.uncertain = True
        try:
            data = self.request("POST", "/assign", params=self.params, token=token)
        except Failure as exc:
            self.uncertain = exc.uncertain
            raise
        self.endpoint = data["endpoint"]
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
                emit(label="Waiting to retry…", prefix=prefix, detail=exc.detail, deadline=monotonic() + delay)
                # Keep each platform sleep well within its system time range.
                while delay > 3600:
                    sleep(3600)
                    delay -= 3600
                sleep(delay)

    def wait_for_release(self, endpoint, seconds, *, distinguish_active=False):
        observed = None
        deadline = monotonic() + seconds
        while (remaining := deadline - monotonic()) > 0:
            delay = .5
            try:
                data = self.request("GET", "/assignments", timeout=min(2, remaining))
            except Failure as exc:
                observed = None
                if not exc.retry:
                    raise
                delay = max(delay, exc.delay)
            else:
                assignments = data.get("assignments")
                if not isinstance(assignments, list) or any(
                    not isinstance(item, dict) or not valid_endpoint(item.get("endpoint"))
                    for item in assignments
                ):
                    raise Failure("Google Colab returned an invalid assignment list")
                if all(item["endpoint"] != endpoint for item in assignments):
                    return True
                observed = False
            if delay >= deadline - monotonic():
                break
            sleep(delay)
        return observed if distinguish_active else False

    def cleanup(self):
        if not self.endpoint and not self.uncertain:
            return
        emit(label="Checking Colab VM…", detail="checking whether allocation completed")
        cleanup_deadline = monotonic() + 10
        if not self.endpoint:
            # Allow late allocation to become visible, then reserve time
            # for both release calls inside the supervisor's 11-second grace.
            deadline = cleanup_deadline - 4.5
            while (remaining := deadline - monotonic()) > 0:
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
                sleep(max(0, min(.45, deadline - monotonic())))
        if not self.endpoint:
            emit(error="Colab did not confirm a VM ID after reconciliation. No identified VM could be stopped.",
                 unconfirmed=True)
            return
        path = "/unassign/" + self.endpoint
        # Fetching a token is read-only. A ConnectTimeout is known not to
        # deliver the POST; other POST failures may already have stopped it.
        for attempt in range(2):
            try:
                release = self.request("GET", path, timeout=2)
            except Failure as exc:
                retry, delay = exc.retry, exc.delay
            else:
                token = release.get("token")
                if not isinstance(token, str) or not token:
                    break
                try:
                    self.request("POST", path, token=token, timeout=2)
                except Failure as exc:
                    retry = exc.retry and not exc.uncertain and exc.http_status is None
                    delay = exc.delay
                else:
                    break
            delay = max(.25, delay)
            if attempt or not retry or monotonic() + delay + 2 >= cleanup_deadline:
                break
            sleep(delay)
        if not self.wait_for_release(self.endpoint, cleanup_deadline - monotonic()):
            raise Failure("VM release could not be confirmed")
        return True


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
                 variant=allocation.params["variant"], accelerator=allocation.params["accelerator"],
                 machine_shape="HIGH_RAM" if allocation.params.get("shape") == "hm" else "STANDARD",
                 _release_grant=release_grant(allocation.session))
    pending = Path(store).with_suffix(".tmp")
    with os.fdopen(os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
        json.dump({name: state}, out)
    pending.replace(store)


def debug_error(exc, debug):
    if debug:
        from traceback import extract_tb
        # No exception repr, request URL, response body or frame locals.
        emit(debug=type(exc).__name__)
        for frame in extract_tb(exc.__traceback__):
            emit(debug=f"  {Path(frame.filename).name}:{frame.lineno} in {frame.name}")


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "--stop":
        endpoint = sys.argv[2]
        grant = sys.stdin.read(65)
        if not valid_endpoint(endpoint) or not re.fullmatch(r"[0-9a-f]{64}", grant):
            return 1
        try:
            session, write_session = connect()
            if release_grant(session) != grant:
                return 1
            backend = Allocation(session, "NONE", "DEFAULT", False, write_session=write_session)
            backend.endpoint = endpoint
            backend.cleanup()
            return 0
        except (Failure, OSError):
            return 1
    store, name, accelerator, variant, high_mem, attempts, debug, timeout, backoff = sys.argv[1:]
    backend = None
    status = 1
    try:
        try:
            backend = Allocation(None, accelerator, variant, high_mem == "1", float(timeout),
                                 authenticate=connect)
            result = backend.run(int(attempts), float(backoff))
            save_session(store, name, result, backend)
            status = 0
        finally:
            # Stop taking SIGINT before reporting an error, not after it.
            # Otherwise a cancellation during error reporting can bypass
            # reconciliation of a POST whose result is still uncertain.
            signal(SIGINT, SIG_IGN)
    except KeyboardInterrupt:
        status = 130
    except Failure as exc:
        if exc.retry_after_hint:
            emit(error=str(exc), retry_after=exc.delay)
        else:
            emit(error=str(exc))
        debug_error(exc, debug == "1")
    except Exception as exc:
        emit(error="Unexpected error while creating a Colab VM. Use --debug for details.")
        debug_error(exc, debug == "1")
    finally:
        # After atomic publication, only the launcher may stop this VM.
        if backend and status != 0 and not Path(store).is_file():
            try:
                if backend.cleanup() is True:
                    emit(released=True)
            except Exception as exc:
                if backend.endpoint:
                    emit(error=f"Could not verify release of VM {backend.endpoint!r}; check 'colab sessions'.",
                         unconfirmed=True)
                else:
                    emit(error="Colab did not confirm a VM ID; no identified VM could be stopped.",
                         unconfirmed=True)
                debug_error(exc, debug == "1")
    return status


if __name__ == "__main__":
    sys.exit(main())
