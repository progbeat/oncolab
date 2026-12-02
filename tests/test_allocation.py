import asyncio
import io
import json
import os
import signal
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from shutil import which
from types import SimpleNamespace
from unittest.mock import Mock, patch
import sys

from allocator_fixture import fake_colab
from oncolab import allocation, allocation_worker as worker, cli, vm

from process_fixture import running_process


class Protocol(unittest.TestCase):
    def test_diagnostic_writer_does_not_require_a_system_cat(self):
        from oncolab import diagnostics

        spawn = asyncio.create_subprocess_exec

        async def without_cat(executable, *args, **kwargs):
            if executable == "/bin/cat":
                raise FileNotFoundError(executable)
            return await spawn(executable, *args, **kwargs)

        with (tempfile.TemporaryFile() as output,
              patch.object(asyncio, "create_subprocess_exec", side_effect=without_cat),
              patch.dict(os.environ, {"PATH": ""})):
            self.assertTrue(asyncio.run(diagnostics.diagnostic_bytes_async(
                b"release unconfirmed\n", output, deadline=time.monotonic() + 2)))
            output.seek(0)
            self.assertEqual(output.read(), b"release unconfirmed\n")

    def test_release_warning_uses_only_safe_worker_details(self):
        with tempfile.TemporaryDirectory() as tmp:
            auth = [sys.executable, "-c", f"import sys; print('private detail', file=sys.stderr); sys.exit({worker.STOP_AUTH})"]
            for command, detail in (
                (auth, f"Worker status {worker.STOP_AUTH}: Could not load Colab credentials"),
                ([sys.executable], "Worker status 2: Could not open the release worker"),
            ):
                for debug in (False, True):
                    with (self.subTest(worker=detail, debug=debug), patch.object(vm, "files", return_value=Path(tmp)),
                          patch.object(vm, "colab_python", return_value=command), patch("sys.stderr", new_callable=io.StringIO) as stderr):
                        session = vm.VMSession(None, False, debug=debug)
                        session.record = ("fixture-vm", None)
                        asyncio.run(session.stop())
                    warning, *details = stderr.getvalue().splitlines()
                    self.assertIn("[VM release unconfirmed]", warning)
                    self.assertIn("fixture-vm", warning)
                    self.assertEqual(details, [f"  {detail}"] if debug else [])

    def test_default_retry_starts_at_one_second_and_respects_server_delay(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(sys, "argv", ["oncolab", "true"]):
            _, args, _ = cli.parse_args()
        self.assertEqual(args.retry_backoff, 1)
        allocator = worker.Allocation(None, "NONE", "DEFAULT", False)
        allocator.attempt = Mock(side_effect=[
            worker.Failure("temporary", retry=True),
            worker.Failure("temporary", retry=True, delay=9),
            {"endpoint": "fixture"},
        ])
        with patch.object(worker, "sleep") as sleep, patch.object(worker, "emit"):
            self.assertEqual(allocator.run(4), {"endpoint": "fixture"})
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 9])

    def test_immediate_allocation_retry_does_not_announce_a_wait(self):
        backend = worker.Allocation(None, "NONE", "DEFAULT", False)
        with (patch.object(backend, "attempt", side_effect=[worker.Failure("network error", retry=True), {}]),
              patch.object(worker, "emit") as emit):
            backend.run(2, backoff=0)
        self.assertEqual([c.kwargs["label"] for c in emit.call_args_list], ["Creating Colab VM…"] * 2)

    def test_auth_flow_is_not_entered_when_credentials_are_missing(self):
        hidden_login = Mock(side_effect=AssertionError("unexpected interactive login"))
        auth = SimpleNamespace(_run_remote_flow=hidden_login)
        auth.get_credentials = lambda: auth._run_remote_flow({})
        with self.assertRaisesRegex(worker.Failure, "colab sessions"):
            worker.credential_session(auth, Mock())
        hidden_login.assert_not_called()
        self.assertIs(auth._run_remote_flow, hidden_login)

    def test_expired_credentials_with_transient_refresh_failure_are_retried(self):
        class RefreshError(Exception):
            retryable = True

        class Credentials:
            def refresh(self, request):
                raise RefreshError()

        refresh = Credentials.refresh
        auth = SimpleNamespace(Credentials=Credentials, _run_remote_flow=Mock())

        def load():
            try:
                Credentials().refresh(None)
            except RefreshError:
                return auth._run_remote_flow({})
            self.fail("refresh should fail")

        auth.get_credentials = load
        backend = worker.Allocation(None, "NONE", "DEFAULT", False, authenticate=Mock(side_effect=[
            worker.Failure("transient", retry=True),
            (None, None),
        ]))
        with self.assertRaisesRegex(worker.Failure, "sign-in service is temporarily unavailable") as observed:
            worker.credential_session(auth, Mock(), RefreshError)
        self.assertTrue(observed.exception.retry)
        self.assertIs(Credentials.refresh, refresh)
        backend.authenticate.side_effect = [observed.exception, (None, None)]
        with (patch.object(backend, "attempt", return_value={"endpoint": "test"}) as attempt,
              patch.object(worker, "sleep") as sleep, patch.object(worker, "emit")):
            self.assertEqual(backend.run(2), {"endpoint": "test"})
        attempt.assert_called_once()
        sleep.assert_called_once_with(1)

    def test_auth_refresh_is_available_to_read_requests_only(self):
        credentials = object()
        auth = SimpleNamespace(_run_remote_flow=Mock(),
                               get_credentials=lambda: SimpleNamespace(credentials=credentials))
        new_session = Mock()
        reader, writer = worker.credential_session(auth, new_session)
        self.assertIs(reader.credentials, credentials)
        self.assertIs(writer, new_session.return_value)
        new_session.assert_called_once_with(credentials, max_refresh_attempts=0)

    def test_wire_parameters_and_http_errors(self):
        class NetworkException(Exception):
            pass
        class RefreshError(Exception):
            retryable = True
        exceptions = SimpleNamespace(RefreshError=RefreshError, TransportError=NetworkException)
        class TruncatedResponse(Exception):
            pass
        class CorruptResponse(Exception):
            pass
        class CertificateError(ConnectionError):
            pass
        class ProxyError(ConnectionError):
            pass
        class ConnectTimeout(TimeoutError):
            pass
        requests = SimpleNamespace(ConnectTimeout=ConnectTimeout, Timeout=TimeoutError, ConnectionError=ConnectionError,
                                   ChunkedEncodingError=TruncatedResponse, ContentDecodingError=CorruptResponse,
                                   ProxyError=ProxyError,
                                   SSLError=CertificateError)
        class NewConnectionError(Exception):
            pass
        class ReadTimeoutError(Exception):
            pass
        class MaxRetryError(Exception):
            def __init__(self, reason):
                self.reason = reason
        class UrllibProxyError(Exception):
            def __init__(self, original_error):
                self.original_error = original_error
        urllib3 = SimpleNamespace(MaxRetryError=MaxRetryError, NewConnectionError=NewConnectionError,
                                  ProxyError=UrllibProxyError, ReadTimeoutError=ReadTimeoutError)
        with patch.dict(sys.modules, {"google.auth.exceptions": exceptions, "requests.exceptions": requests,
                                      "urllib3.exceptions": urllib3}):
            session = Mock()
            def http(status, delay=None):
                return SimpleNamespace(status_code=status, headers={"Retry-After": str(delay)} if delay else {})

            backend = worker.Allocation(session, "T4", "GPU", True)
            session.request.return_value = http(503, 9)
            with self.assertRaises(worker.Failure) as refusal:
                backend.request("POST", "/assign", params=backend.params, token="xsrf")
            self.assertEqual((refusal.exception.retry, refusal.exception.delay, refusal.exception.uncertain), (True, 9, True))
            wire = session.request.call_args.kwargs
            self.assertEqual(wire["params"], {"authuser": "0", **backend.params})
            self.assertEqual(wire["headers"]["X-Goog-Colab-Token"], "xsrf")
            self.assertFalse(wire["allow_redirects"])

            for response, hint, retry, uncertain in (
                (http(400), "rejected T4", False, False),
                (TimeoutError(), "timed out", True, True),
                (TruncatedResponse(), "Could not reach Google Colab", True, True),
                (CertificateError(), "trusted certificates", False, True),
                (ProxyError("407 Proxy Authentication Required"), "proxy requires authentication", False, False),
                (RefreshError(), "sign-in service is temporarily unavailable", True, False),
                (NetworkException(), "Could not reach Google Colab", True, False),
                (ConnectionError(MaxRetryError(NewConnectionError())), "Could not reach Google Colab", True, False),
                (ProxyError(MaxRetryError(UrllibProxyError(NewConnectionError()))), "Could not reach Google Colab", True, False),
                (ProxyError(MaxRetryError(UrllibProxyError(TimeoutError()))), "Could not reach Google Colab", True, True),
            ):
                with self.subTest(response=type(response).__name__, hint=hint, uncertain=uncertain):
                    session.request.side_effect = [response]
                    with self.assertRaisesRegex(worker.Failure, hint) as refusal:
                        backend.request("POST", "/assign")
                    self.assertEqual((refusal.exception.retry, refusal.exception.uncertain), (retry, uncertain))

            for path in ("/assignments", "/unassign/own-vm"):
                session.request.side_effect = [http(429, 1)]
                with self.assertRaises(worker.Failure) as refusal:
                    backend.request("GET", path)
                self.assertEqual((refusal.exception.retry, refusal.exception.delay), (True, 1))

            def ok(**payload):
                return SimpleNamespace(status_code=200, text=json.dumps(payload))

            # The VM may have stopped itself before the local launcher arrives.
            session.request.reset_mock()
            session.request.side_effect = [http(404), ok(assignments=[])]
            backend.stop("own-vm")
            self.assertEqual([c.args for c in session.request.call_args_list],
                             [("GET", worker.API + "/unassign/own-vm"), ("GET", worker.API + "/assignments")])

            for stop_failure, retry, reauth in (
                (http(429, 1), True, False),
                (http(401), True, True),
                (CorruptResponse(), False, False),
            ):
                with self.subTest(retry_stop=retry, refresh=reauth):
                    session.request.reset_mock()
                    session.request.side_effect = [
                        ok(token="release"), stop_failure,
                        *([ok(token="fresh"), ok()] if retry else []),
                        ok(assignments=[]),
                    ]
                    with (patch.object(worker, "sleep") as sleep,
                          patch.object(backend, "refresh_credentials", create=True) as refresh):
                        backend.stop("own-vm")
                    routes = [("GET", "/unassign/own-vm"), ("POST", "/unassign/own-vm")]
                    self.assertEqual([c.args for c in session.request.call_args_list],
                                     [(method, worker.API + route)
                                      for method, route in routes * (2 if retry else 1)
                                      + [("GET", "/assignments")]])
                    if reauth:
                        refresh.assert_called_once()
                        self.assertGreater(refresh.call_args.args[0], 0)
                        self.assertLessEqual(refresh.call_args.args[0], 3)
                        self.assertEqual(session.request.call_args_list[3].kwargs["headers"]["X-Goog-Colab-Token"],
                                         "fresh")
                    else:
                        refresh.assert_not_called()
                    if retry and not reauth:
                        sleep.assert_called_once_with(1)
                    else:
                        sleep.assert_not_called()

            # colab new reuses an existing assignment or posts the freshly returned
            # token for the same notebook. A failed lookup never authorizes a POST.
            for failure, reason in ((http(503), "503 unavailable"), (TimeoutError(), "request timed out"),
                                    (ConnectionError(ReadTimeoutError()), "request timed out")):
                with self.subTest(reason=reason):
                    session.request.reset_mock()
                    session.request.side_effect = [
                        ok(token="first"), failure, http(429, 5), ok(token="renewed"), ok(endpoint="vm"),
                    ]
                    backend = worker.Allocation(session, "A100", "GPU", True)
                    with (patch.object(worker, "sleep") as sleep, patch.object(worker, "emit") as emit,
                          patch.object(worker, "monotonic", return_value=100)):
                        self.assertEqual(backend.run(3), {"endpoint": "vm"})
                    waits = [c.kwargs for c in emit.call_args_list if c.kwargs["label"] == "Waiting to retry…"]
                    self.assertEqual([(w["detail"], w["deadline"]) for w in waits],
                                     [(reason, 101), ("HTTP 429: Colab is rate limiting requests", 105)])
                    calls = session.request.call_args_list
                    self.assertEqual([c.args[0] for c in calls], ["GET", "POST", "GET", "GET", "POST"])
                    self.assertEqual(calls[-1].kwargs["headers"]["X-Goog-Colab-Token"], "renewed")
                    self.assertEqual({c.kwargs["params"]["nbh"] for c in calls}, {backend.params["nbh"]})
                    self.assertEqual(calls[1].kwargs["params"]["shape"], "hm")
                    self.assertEqual([c.args[0] for c in sleep.call_args_list], [1, 5])

            session.request.reset_mock()
            session.request.side_effect = [ok(token="first"), http(503), ok(endpoint="existing")]
            backend = worker.Allocation(session, "NONE", "DEFAULT", False)
            with patch.object(worker, "sleep"), patch.object(worker, "emit"):
                self.assertEqual(backend.run(2), {"endpoint": "existing"})
            self.assertEqual([c.args[0] for c in session.request.call_args_list], ["GET", "POST", "GET"])

    def test_creating_and_waiting_show_the_same_requested_target_and_attempt(self):
        for accelerator, variant, high_mem, target in (
            ("NONE", "DEFAULT", False, "CPU"),
            ("NONE", "DEFAULT", True, "CPU High-RAM"),
            ("T4", "GPU", False, "T4"),
            ("T4", "GPU", True, "T4 High-RAM"),
            ("L4", "GPU", True, "L4"),
            ("V5E1", "TPU", True, "V5E1"),
        ):
            with self.subTest(target=target):
                backend = worker.Allocation(None, accelerator, variant, high_mem)
                with (patch.object(backend, "attempt", side_effect=[
                    worker.Failure("HTTP 503", retry=True, detail="503 unavailable"),
                    {"endpoint": "test"},
                ]), patch.object(worker, "emit") as emit, patch.object(worker, "sleep")):
                    self.assertEqual(backend.run(4), {"endpoint": "test"})
                first, wait, second = [call.kwargs for call in emit.call_args_list]
                self.assertEqual(first, {"label": "Creating Colab VM…", "prefix": f"{target} · attempt 1/4"})
                self.assertEqual(wait["label"], "Waiting to retry…")
                self.assertEqual(wait["prefix"], first["prefix"])
                self.assertEqual(wait["detail"], "503 unavailable")
                self.assertEqual(second, {"label": "Creating Colab VM…", "prefix": f"{target} · attempt 2/4"})

    def test_countdown_preserves_attempt_and_does_not_round_to_zero_early(self):
        label = allocation.AllocationLabel()
        label.state = ("Creating Colab VM…", "", None, "CPU · attempt 3")
        self.assertEqual(label.detail(), "CPU · attempt 3")
        label.state = ("Waiting to retry…", "time out", 100.01, "CPU · attempt 3")
        with patch.object(allocation, "monotonic", return_value=100):
            self.assertEqual(label.detail(), "CPU · attempt 3 · 0.1s · time out")
        with patch.object(allocation, "monotonic", return_value=100.2):
            self.assertEqual(label.detail(), "CPU · attempt 3 · 0.0s · time out")
        label.state = ("Waiting to retry…", "HTTP 503", 90100, "T4 High-RAM · attempt 2/4")
        with patch.object(allocation, "monotonic", return_value=100):
            self.assertEqual(label.detail(), "T4 High-RAM · attempt 2/4 · 1.1d · HTTP 503")

    def test_short_allocation_wait_requests_a_redraw_on_arrival(self):
        async def run():
            stream = asyncio.StreamReader()
            for event in (dict(label="Waiting to retry…", detail="503 unavailable", deadline=time.monotonic() + .02),
                          dict(label="Creating Colab VM…")):
                stream.feed_data((json.dumps(event) + "\n").encode())
            stream.feed_eof()
            seen = []
            label = allocation.AllocationLabel(lambda: seen.append(label.state[:2]))
            proc = SimpleNamespace(stdout=stream, wait=unittest.mock.AsyncMock(return_value=0))
            await allocation.supervise(proc, label, [], Mock(), budget=5)
            self.assertEqual(seen, [("Waiting to retry…", "503 unavailable"), ("Creating Colab VM…", "")])

        asyncio.run(run())

    def test_retry_after_preserves_multi_day_delay(self):
        self.assertEqual(worker.retry_after("172800"), 172800)

    def test_long_server_holdoff_is_waited_only_when_unlimited(self):
        backend = worker.Allocation(None, "NONE", "DEFAULT", False)
        holdoff = worker.Failure("HTTP 503", retry=True, delay=180)
        for attempts in (4, 0):
            with (patch.object(backend, "attempt", side_effect=[holdoff, {"endpoint": "test"}]),
                  patch.object(worker, "sleep") as sleep, patch.object(worker, "emit")):
                if attempts:
                    with self.assertRaises(worker.Failure):
                        backend.run(attempts)
                    sleep.assert_not_called()
                else:
                    self.assertEqual(backend.run(attempts), {"endpoint": "test"})
                    sleep.assert_called_once_with(180)

    def test_final_refusal_does_not_sleep(self):
        backend = worker.Allocation(None, "V6E1", "TPU", True)
        self.assertNotIn("shape", backend.params)
        with (patch.object(backend, "attempt", side_effect=worker.Failure("HTTP 412")) as attempt,
              patch.object(worker, "emit"), patch.object(worker, "sleep") as sleep):
            with self.assertRaisesRegex(worker.Failure, "HTTP 412"):
                backend.run(0)
        attempt.assert_called_once()
        sleep.assert_not_called()

    def test_signal_during_allocation_timeout_does_not_restart_reconciliation(self):
        async def exercise():
            interrupted = asyncio.Event()
            proc = SimpleNamespace(
                stdout=asyncio.StreamReader(), send_signal=Mock(side_effect=lambda _: interrupted.set()),
                wait=unittest.mock.AsyncMock(return_value=130),
            )
            cleanup = asyncio.create_task(allocation.supervise(
                proc, allocation.AllocationLabel(), [], Mock(), budget=0,
            ))
            async with asyncio.timeout(2):
                await interrupted.wait()
                cleanup.cancel()
                await asyncio.sleep(0)
                proc.stdout.feed_eof()
                with self.assertRaises(asyncio.CancelledError):
                    await cleanup
            proc.send_signal.assert_called_once_with(signal.SIGINT)
            proc.wait.assert_awaited_once()

        asyncio.run(exercise())

    def test_interrupt_during_failed_allocation_finishes_the_stop(self):
        backend = Mock(endpoint="own-vm")
        backend.run.return_value = {}  # Missing SSH details after allocation.
        def stop():
            signal.raise_signal(signal.SIGINT)
            backend.stop(backend.endpoint)
        backend.cleanup.side_effect = stop
        with tempfile.TemporaryDirectory() as tmp:
            argv = ["worker", str(Path(tmp) / "store"), "vm", "NONE", "DEFAULT", "0", "1", "0", "2", "1"]
            with patch.object(worker, "Allocation", return_value=backend), patch.object(sys, "argv", argv):
                worker.main(io.StringIO())
        backend.stop.assert_called_once_with("own-vm")

    def test_cancellation_cleanup_releases_only_the_matching_vm(self):
        backend = worker.Allocation(None, "NONE", "DEFAULT", False)
        backend.uncertain = True
        with (patch.object(backend, "request", side_effect=[
            {"token": "not-visible"}, {"token": "still-not-visible"},
            {"endpoint": "own-vm"}, {"token": "release"}, {}, {"assignments": []},
        ]) as request, patch.object(worker, "emit"), patch.object(worker, "sleep")):
            backend.cleanup()
        self.assertEqual([c.args for c in request.call_args_list],
                         [("GET", "/assign")] * 3 + [("GET", "/unassign/own-vm"), ("POST", "/unassign/own-vm"), ("GET", "/assignments")])


    def test_cleanup_leaves_time_for_both_release_requests(self):
        for reconcile in (False, True):
            with self.subTest(reconcile=reconcile):
                backend = worker.Allocation(None, "NONE", "DEFAULT", False)
                if reconcile:
                    backend.uncertain = True
                else:
                    backend.endpoint = "own-vm"
                attempts = []

                def request(method, path, *, timeout, token=None, params=None):
                    attempts.append((method, path))
                    if path == "/assign":
                        return {"endpoint": "own-vm"}
                    if path == "/assignments":
                        return {"assignments": []}
                    if timeout <= 1.5:
                        raise worker.Failure("release request timed out", retry=True, uncertain=method == "POST")
                    return {"token": "release"} if method == "GET" else {}

                with patch.object(backend, "request", side_effect=request), patch.object(worker, "emit"):
                    backend.cleanup()
                expected = [("GET", "/assign")] if reconcile else []
                self.assertEqual(attempts, [*expected, ("GET", "/unassign/own-vm"),
                                           ("POST", "/unassign/own-vm"), ("GET", "/assignments")])

    def test_release_retries_only_a_definitely_unsent_post(self):
        for uncertain in (False, True):
            with self.subTest(uncertain=uncertain):
                backend = worker.Allocation(None, "NONE", "DEFAULT", False)
                failure = worker.Failure("timed out", retry=True, uncertain=uncertain, delay=.75 if uncertain else 0)
                requests = [{"token": "release"}, failure]
                calls = [("GET", "/unassign/own-vm"), ("POST", "/unassign/own-vm")]
                if not uncertain:
                    requests += [{"token": "fresh"}, {}]
                    calls += calls.copy()
                requests += [worker.Failure("HTTP 500", retry=True, delay=1),
                             {"assignments": [{"endpoint": "unrelated-vm"}]}]
                with (patch.object(backend, "request", side_effect=requests) as request,
                      patch.object(worker, "sleep") as sleep):
                    backend.stop("own-vm")
                self.assertEqual([c.args for c in request.call_args_list],
                                 calls + [("GET", "/assignments")] * 2)
                self.assertGreater(request.call_args_list[0].kwargs["timeout"], 1.2)
                self.assertGreater(request.call_args_list[1].kwargs["timeout"], 1.2)
                self.assertEqual([item.args[0] for item in sleep.call_args_list],
                                 [.75 if uncertain else .25, 1])

    def test_release_only_stops_the_exact_visible_vm(self):
        for visible in (False, True):
            backend = Mock()
            backend.assignments.return_value = {"other-vm"} | ({"own-vm"} if visible else set())
            with (self.subTest(visible=visible), patch.object(worker, "connect", return_value=(None, None)),
                  patch.object(worker, "Allocation", return_value=backend)):
                self.assertEqual(worker.stop_owned_vm("own-vm", None), 0 if visible else worker.STOP_NOT_VISIBLE)
            if visible:
                backend.stop.assert_called_once()
                self.assertEqual(backend.stop.call_args.args, ("own-vm",))
            else:
                backend.stop.assert_not_called()

    def test_worker_release_status_identifies_failed_phase(self):
        for phase, expected in (("auth", worker.STOP_AUTH), ("lookup", worker.STOP_LOOKUP),
                                ("stop", worker.STOP_UNCONFIRMED)):
            with self.subTest(phase=phase):
                fail = worker.Failure("raw failure details")
                backend = Mock()
                backend.assignments.return_value = {"own-vm"}
                if phase == "lookup":
                    backend.assignments.side_effect = fail
                if phase == "stop":
                    backend.stop.side_effect = fail
                with (patch.object(worker, "connect", side_effect=fail if phase == "auth" else None,
                                   return_value=(None, None)),
                      patch.object(worker, "Allocation", return_value=backend)):
                    self.assertEqual(worker.stop_owned_vm("own-vm", None), expected)
                if phase != "stop":
                    backend.stop.assert_not_called()

    def test_invalid_oauth_config_reports_release_auth_failure(self):
        for exc in (json.JSONDecodeError("invalid JSON", "", 0),
                    UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid byte")):
            with (self.subTest(type=type(exc).__name__),
                  patch.object(worker, "connect", side_effect=exc),
                  patch.object(worker, "Allocation") as allocator):
                self.assertEqual(worker.stop_owned_vm("own-vm", None), worker.STOP_AUTH)
                allocator.assert_not_called()

    def test_stop_retries_transient_preflight_failures(self):
        backend = Mock()
        transient = worker.Failure("temporarily unavailable", retry=True, delay=.5)
        backend.assignments.side_effect = [transient, {"own-vm"}]
        with (patch.object(worker.sys, "argv", ["worker", "--stop", "own-vm"]),
              patch.object(worker.sys, "stdin", io.StringIO("a" * 64)),
              patch.object(worker, "connect", side_effect=[transient, (None, None)]) as connect,
              patch.object(worker, "release_grant", return_value="b" * 64),
              patch.object(worker, "Allocation", return_value=backend),
              patch.object(worker, "sleep") as sleep):
            self.assertEqual(worker.main(), 0)
        self.assertEqual(connect.call_count, 2)
        self.assertEqual(backend.assignments.call_count, 2)
        self.assertEqual([item.args[0] for item in sleep.call_args_list], [.5, .5])
        self.assertEqual(backend.stop.call_args.args, ("own-vm",))
        self.assertEqual(backend.stop.call_count, 1)

    def test_slow_auth_does_not_use_entire_ownership_lookup_window(self):
        for auth_time, lookup_limit in ((3.1, 2), (7.4, 1.4), (7.6, 1.35)):
            with self.subTest(auth_time=auth_time):
                now = 0
                backend = Mock()

                def connect():
                    nonlocal now
                    now = auth_time
                    return None, None

                def assignments(*, timeout):
                    nonlocal now
                    now += timeout
                    return {"own-vm"}

                backend.assignments.side_effect = assignments
                with (patch.object(worker, "monotonic", side_effect=lambda: now),
                      patch.object(worker, "connect", side_effect=connect),
                      patch.object(worker, "Allocation", return_value=backend)):
                    self.assertEqual(worker.stop_owned_vm("own-vm", None), 0)
                backend.assignments.assert_called_once()
                self.assertAlmostEqual(backend.assignments.call_args.kwargs["timeout"], lookup_limit)
                backend.stop.assert_called_once()
                self.assertAlmostEqual(backend.stop.call_args.kwargs["timeout"], 13 - auth_time - lookup_limit)

    def test_cancellation_does_not_reconcile_before_server_holdoff(self):
        backend = worker.Allocation(None, "NONE", "DEFAULT", False)
        backend.uncertain = True
        backend.reconcile_after = 280
        with (patch.object(worker, "monotonic", return_value=100),
              patch.object(backend, "lookup") as lookup, patch.object(worker, "emit")):
            warning = backend.cleanup()
        lookup.assert_not_called()
        self.assertIn("no identified VM could be stopped", warning)

    def test_session_store_is_private_and_accepts_numeric_string_ttl(self):
        backend = worker.Allocation(None, "NONE", "DEFAULT", False)
        backend.endpoint = "only-test-vm"
        info = dict(url="https://test.colab.dev/", token="proxy-fixture", tokenExpiresInSeconds="3600")
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "sessions.json"
            worker.save_session(store, "only-test-session", {"runtimeProxyInfo": info}, backend)
            self.assertEqual(store.stat().st_mode & 0o777, 0o600)
            self.assertEqual(json.loads(store.read_text())["only-test-session"]["endpoint"], "only-test-vm")

    def test_sigint_at_successful_handoff_releases_vm(self):
        for grant in ("a" * 64, None):
            with self.subTest(grant_present=grant is not None):
                with tempfile.TemporaryDirectory() as tmp:
                    store = Path(tmp) / "sessions.json"
                    store.write_text(json.dumps({"oncolab-000000000000": {"endpoint": "fixture-vm", "_release_grant": grant}}))
                    async def allocated(*args):
                        signal.raise_signal(signal.SIGINT)
                        return 0

                    with (patch.object(cli, "run_allocator", side_effect=allocated),
                          patch("oncolab.vm.stop_vm", return_value=0) as stop,
                          patch.object(cli, "cancel_footer", return_value="[cancelled]")):
                        self.assertEqual(cli.execute(SimpleNamespace(debug=False), ["true"], {}, None, None,
                                                     (), {}, False, False, store), 130)
                    stop.assert_awaited_once_with("fixture-vm", grant)
                    stop.assert_called_once()


class InstalledCLI(unittest.IsolatedAsyncioTestCase):
    def run_cli(self, mode, tmp, debug=False, *, stderr=subprocess.PIPE):
        fake_colab(Path(tmp))
        env = dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", XDG_CONFIG_HOME=tmp, TEST_ALLOCATION=mode,
                   TEST_ALLOCATION_READY=str(Path(tmp) / "ready"))
        flags = ["--debug"] if debug else []
        return running_process([which("oncolab"), *flags, "--", "true"], env=env, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=stderr)

    async def test_noninteractive_login_fails_with_instruction(self):
        with tempfile.TemporaryDirectory() as tmp:
            async with self.run_cli("login", tmp) as proc:
                out, err = await asyncio.wait_for(proc.communicate(), 8)
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(out, b"")
                self.assertIn(b"Run 'colab sessions'", err)
                self.assertNotIn(b"Traceback", err)

    async def test_allocator_crash_is_actionable_without_raw_traceback(self):
        for debug in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                async with self.run_cli("crash", tmp, debug) as proc:
                    out, err = await asyncio.wait_for(proc.communicate(), 8)
                    self.assertEqual(proc.returncode, 2)
                    self.assertEqual(out, b"")
                    self.assertIn(b"The Colab allocator exited unexpectedly", err)
                    self.assertNotIn(b"Traceback", err)
                    self.assertNotIn(b"secret-token", err)
                    self.assertEqual(b"auth.py:12 in open_session" in err, debug)

    async def test_unconfirmed_vm_reports_one_actionable_outcome_without_color_to_pipe(self):
        with tempfile.TemporaryDirectory() as tmp:
            async with self.run_cli("unconfirmed", tmp) as proc:
                out, err = await asyncio.wait_for(proc.communicate(), 8)
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(out, b"")
                self.assertEqual(err, b"[VM creation unconfirmed] HTTP 503: Colab service unavailable. "
                                      b"Could not confirm allocation; check 'colab sessions'.\n")

    async def test_server_holdoff_uses_compact_duration_in_final_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            async with self.run_cli("holdoff", tmp) as proc:
                out, err = await asyncio.wait_for(proc.communicate(), 8)
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(out, b"")
                self.assertEqual(err, b"[VM creation failed] HTTP 429: Colab is rate limiting requests; retry after 1.1d\n")

    def test_cancel_during_allocator_spawn_still_signals_worker(self):
        with tempfile.TemporaryDirectory() as tmp:
            started, cancelled = Path(tmp) / "started", Path(tmp) / "cancelled"
            script = """
import signal, sys, time
from pathlib import Path
def stop(*_):
    Path(sys.argv[2]).touch()
    raise SystemExit(130)
signal.signal(signal.SIGINT, stop)
Path(sys.argv[1]).touch()
time.sleep(4)
"""

            async def exercise():
                loop = asyncio.get_running_loop()
                spawn = loop.subprocess_exec
                finish_spawn = asyncio.Event()

                async def delayed_spawn(*args, **kwargs):
                    transport = await spawn(*args, **kwargs)
                    await finish_spawn.wait()
                    return transport

                with patch.object(loop, "subprocess_exec", side_effect=delayed_spawn):
                    worker_task = asyncio.create_task(allocation.launch(
                        [sys.executable, "-c", script, str(started), str(cancelled)],
                        allocation.AllocationLabel(), [], debug=False, budget=5,
                    ))
                    async with asyncio.timeout(3):
                        while not started.exists():
                            await asyncio.sleep(.01)
                        worker_task.cancel()
                        await asyncio.sleep(0)
                        finish_spawn.set()
                        with self.assertRaises(asyncio.CancelledError):
                            await worker_task

            asyncio.run(exercise())
            self.assertTrue(cancelled.exists())

    def test_hard_cancel_does_not_wait_for_inherited_allocator_stdout(self):
        with tempfile.TemporaryDirectory() as tmp:
            ready = Path(tmp) / "helper"
            worker_script = (
                "import signal, subprocess, sys, time; from pathlib import Path; "
                "signal.signal(signal.SIGINT, signal.SIG_IGN); "
                "helper = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], "
                "start_new_session=True); Path(sys.argv[1]).write_text(str(helper.pid)); time.sleep(30)"
            )

            async def exercise():
                launch = asyncio.create_task(allocation.launch(
                    [sys.executable, "-c", worker_script, str(ready)], allocation.AllocationLabel(),
                    [], debug=False, budget=15,
                ))
                try:
                    async with asyncio.timeout(4):
                        while not ready.exists() or not ready.read_text():
                            await asyncio.sleep(.02)
                    launch.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(launch, 2)
                finally:
                    if ready.is_file() and ready.read_text():
                        try:
                            os.kill(int(ready.read_text()), signal.SIGKILL)
                        except ProcessLookupError:
                            pass

            with patch.object(allocation, "CANCEL_GRACE", .15):
                asyncio.run(exercise())

    async def test_catchable_signals_during_backoff_exit_promptly(self):
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(number=number), tempfile.TemporaryDirectory() as tmp:
                async with self.run_cli("cancel", tmp) as proc:
                    ready = Path(tmp) / "ready"
                    deadline = time.monotonic() + 8
                    while not ready.exists() and time.monotonic() < deadline:
                        await asyncio.sleep(.02)
                    self.assertTrue(ready.is_file())
                    proc.send_signal(number)
                    out, err = await asyncio.wait_for(proc.communicate(), 5)
                    self.assertEqual(proc.returncode, 128 + number)
                    self.assertEqual(out, b"")
                    self.assertEqual(err, b"[cancelled]\n")


    async def test_closed_diagnostic_pipe_does_not_strand_allocator(self):
        reader, writer = os.pipe()
        os.close(reader)
        with tempfile.TemporaryDirectory() as tmp, os.fdopen(writer, "wb") as broken:
            async with self.run_cli("cancel", tmp, stderr=broken) as proc:
                ready = Path(tmp) / "ready"
                deadline = time.monotonic() + 8
                while not ready.exists() and time.monotonic() < deadline:
                    await asyncio.sleep(.02)
                self.assertTrue(ready.is_file())
                proc.send_signal(signal.SIGINT)
                self.assertEqual(await asyncio.wait_for(proc.wait(), 5), 130)


    async def test_full_diagnostic_pipe_does_not_hold_failed_allocator(self):
        reader, writer = os.pipe()
        try:
            os.set_blocking(writer, False)
            with self.assertRaises(BlockingIOError):
                while True:
                    os.write(writer, b"x" * 4096)
            os.set_blocking(writer, True)
            with tempfile.TemporaryDirectory() as tmp:
                async with self.run_cli("login", tmp, stderr=writer) as proc:
                    self.assertEqual(await asyncio.wait_for(proc.wait(), 5), 1)
        finally:
            os.close(reader)
            os.close(writer)
