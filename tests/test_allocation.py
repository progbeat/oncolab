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

    def test_vm_release_debug_reports_safe_status_after_warning(self):
        script = ("import sys; print('RuntimeError: sensitive value', file=sys.stderr); "
                  f"sys.exit({worker.STOP_AUTH})")
        for debug in (False, True):
            with (self.subTest(debug=debug),
                  patch.object(vm, "colab_python", return_value=[sys.executable, "-c", script]),
                  patch("sys.stderr", new_callable=io.StringIO) as stderr):
                session = vm.VMSession(None, False, debug=debug)
                session.record = ("fixture-vm", None)
                async def release():
                    async with session:
                        pass

                asyncio.run(release())
                lines = stderr.getvalue().splitlines()
                self.assertTrue(session.unconfirmed)
                self.assertIn("[VM release unconfirmed]", lines[0])
                self.assertIn("fixture-vm", lines[0])
                self.assertEqual(lines[1:], [f"  Worker status {worker.STOP_AUTH}: "
                                             "Could not load Colab credentials"] if debug else [])

    def test_vm_release_debug_distinguishes_a_missing_worker(self):
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(vm, "files", return_value=Path(tmp)),
              patch.object(vm, "colab_python", return_value=[sys.executable]),
              patch("sys.stderr", new_callable=io.StringIO) as stderr):
            session = vm.VMSession(None, False, debug=True)
            session.record = ("fixture-vm", None)
            async def release():
                async with session:
                    pass

            asyncio.run(release())
            self.assertIn("Worker status 2: Could not open the release worker", stderr.getvalue())
            self.assertNotIn(tmp, stderr.getvalue())

    def test_background_release_only_stops_the_original_vm_if_still_assigned(self):
        for assignments in ({"other-vm"}, {"fixture-vm", "other-vm"}):
            with (self.subTest(assignments=assignments),
                  patch.object(worker, "connect", return_value=(Mock(), None)),
                  patch.object(worker, "release_grant", return_value="a" * 64),
                  patch.object(worker.Allocation, "assignments", return_value=assignments) as list_vms,
                  patch.object(worker.Allocation, "stop") as stop):
                self.assertEqual(worker.stop_owned_vm("fixture-vm", "a" * 64, only_if_assigned=True), 0)
                list_vms.assert_called_once()
                if "fixture-vm" in assignments:
                    self.assertEqual(stop.call_args.args, ("fixture-vm",))
                else:
                    stop.assert_not_called()

    def test_background_release_cannot_confirm_absence_under_a_different_grant(self):
        for grant in ("a" * 64, None):
            with (self.subTest(grant=grant),
                  patch.object(worker, "connect", return_value=(Mock(), None)),
                  patch.object(worker, "release_grant", return_value="b" * 64),
                  patch.object(worker.Allocation, "assignments", return_value={"unrelated-vm"}),
                  patch.object(worker.Allocation, "stop") as stop):
                status = worker.stop_owned_vm("fixture-vm", grant, only_if_assigned=True)
                self.assertEqual(status, worker.STOP_NOT_VISIBLE)
                stop.assert_not_called()

    def test_background_release_keeps_pid_if_closing_credentials_fails(self):
        with tempfile.TemporaryFile() as credentials:
            class CloseError:
                write = credentials.write
                seek = credentials.seek
                fileno = credentials.fileno
                def __enter__(self):
                    return self
                def __exit__(self, *_):
                    self.close()
                def close(self):
                    raise OSError("temporary credential close failed")
            with (patch.object(vm, "TemporaryFile", return_value=CloseError()),
                  patch.object(vm, "release_command", return_value=[sys.executable]),
                  patch.object(vm, "spawn_with_fds", return_value=4321) as spawn):
                self.assertEqual(vm.check_release_in_background("fixture-vm", "a" * 64), 4321)
            spawn.assert_called_once()

    def test_detached_release_does_not_inherit_the_callers_extra_descriptors(self):
        from oncolab.processes import spawn_with_fds

        with tempfile.TemporaryFile() as extra:
            fd = extra.fileno()
            os.set_inheritable(fd, True)
            code = "import os,sys\ntry: os.fstat(int(sys.argv[1]))\nexcept OSError: sys.exit(0)\nsys.exit(3)"
            child = spawn_with_fds([sys.executable, "-c", code, str(fd)], setsid=True)
            self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]), 0)

    def test_native_spawn_has_a_session_fallback_without_posix_spawn_setsid(self):
        from oncolab.processes import spawn_with_fds

        command = [sys.executable, "-c", "import os,sys; sys.exit(os.getsid(0) != os.getpid())"]
        with patch.object(os, "posix_spawnp", side_effect=NotImplementedError("setsid unavailable")):
            pid = spawn_with_fds(command, setsid=True)
        self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 0)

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
        class MaxRetryError(Exception):
            def __init__(self, reason):
                self.reason = reason
        class UrllibProxyError(Exception):
            def __init__(self, original_error):
                self.original_error = original_error
        urllib3 = SimpleNamespace(MaxRetryError=MaxRetryError, NewConnectionError=NewConnectionError,
                                  ProxyError=UrllibProxyError)
        with patch.dict(sys.modules, {"google.auth.exceptions": exceptions, "requests.exceptions": requests,
                                      "urllib3.exceptions": urllib3}):
            session = Mock()
            session.request.side_effect = [
                SimpleNamespace(status_code=503, headers={"Retry-After": "9"}),
                SimpleNamespace(status_code=400, headers={}),
                TimeoutError(),
                TruncatedResponse(),
                CertificateError("certificate verify failed"),
                ProxyError("Tunnel connection failed: 407 Proxy Authentication Required"),
                RefreshError("temporary identity backend error"),
                NetworkException("refresh transport failed"),
                SimpleNamespace(status_code=429, headers={"Retry-After": "1"}),
                SimpleNamespace(status_code=429, headers={"Retry-After": "1"}),
                ConnectionError(MaxRetryError(NewConnectionError())),
                ProxyError(MaxRetryError(UrllibProxyError(NewConnectionError()))),
                ProxyError(MaxRetryError(UrllibProxyError(TimeoutError()))),
            ]
            backend = worker.Allocation(session, "T4", "GPU", True)
            with self.assertRaises(worker.Failure) as refusal:
                backend.request("POST", "/assign", params=backend.params, token="xsrf")
            self.assertEqual((refusal.exception.retry, refusal.exception.delay, refusal.exception.uncertain),
                             (True, 9, True))
            call = session.request.call_args
            self.assertEqual(call.kwargs["params"], {"authuser": "0", **backend.params})
            self.assertEqual(call.kwargs["headers"]["X-Goog-Colab-Token"], "xsrf")
            self.assertFalse(call.kwargs["allow_redirects"])
            with self.assertRaises(worker.Failure) as refusal:
                backend.request("POST", "/assign")
            self.assertFalse(refusal.exception.retry)
            self.assertIn("rejected T4", str(refusal.exception))
            for _ in range(2):
                with self.assertRaises(worker.Failure) as refusal:
                    backend.request("POST", "/assign")
                self.assertTrue(refusal.exception.uncertain)
                self.assertTrue(refusal.exception.retry)

            for hint in ("trusted certificates", "proxy requires authentication"):
                with self.assertRaisesRegex(worker.Failure, hint) as refusal:
                    backend.request("POST", "/assign")
                self.assertFalse(refusal.exception.retry)

            for hint in ("sign-in service is temporarily unavailable", "Could not reach Google Colab"):
                with self.assertRaisesRegex(worker.Failure, hint) as refusal:
                    backend.request("POST", "/assign")
                self.assertEqual((refusal.exception.retry, refusal.exception.uncertain), (True, False))

            for path in ("/assignments", "/unassign/own-vm"):
                with self.assertRaises(worker.Failure) as refusal:
                    backend.request("GET", path)
                self.assertEqual((refusal.exception.retry, refusal.exception.delay), (True, 1))

            for uncertain in (False, False, True):
                with self.assertRaises(worker.Failure) as refusal:
                    backend.request("POST", "/assign")
                self.assertEqual((refusal.exception.retry, refusal.exception.uncertain), (True, uncertain))

            def ok(**payload):
                return SimpleNamespace(status_code=200, text=json.dumps(payload))

            for stop_failure, retry, reauth in (
                (SimpleNamespace(status_code=429, headers={"Retry-After": "1"}), True, False),
                (SimpleNamespace(status_code=401, headers={}), True, True),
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

            # A throttled reconciliation is retryable after an ambiguous POST,
            # but must not trigger a second POST or change the allocation ID.
            session.request.reset_mock()
            session.request.side_effect = [
                ok(token="assign"), SimpleNamespace(status_code=503, headers={}),
                SimpleNamespace(status_code=429, headers={"Retry-After": "5"}),
                ok(endpoint="existing"),
            ]
            backend = worker.Allocation(session, "A100", "GPU", True)
            with patch.object(worker, "sleep") as sleep, patch.object(worker, "emit"):
                self.assertEqual(backend.run(4), {"endpoint": "existing"})
            calls = session.request.call_args_list
            self.assertEqual([call.args[0] for call in calls], ["GET", "POST", "GET", "GET"])
            self.assertEqual({call.kwargs["params"]["nbh"] for call in calls}, {backend.params["nbh"]})
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 5])

    def test_uncertain_post_reconciles_same_id_before_retry(self):
        backend = worker.Allocation(None, "A100", "GPU", True)
        with (patch.object(backend, "request", side_effect=[
            {"token": "assignment"}, worker.Failure("timeout", retry=True, uncertain=True),
            {"endpoint": "existing"},
        ]) as request, patch.object(worker, "emit") as emit, patch.object(worker, "sleep")):
            self.assertEqual(backend.run(4), {"endpoint": "existing"})
        self.assertEqual([c.args[0] for c in request.call_args_list], ["GET", "POST", "GET"])
        self.assertEqual(len({c.kwargs["params"]["nbh"] for c in request.call_args_list}), 1)
        self.assertEqual(backend.params["shape"], "hm")
        waiting, = [c.kwargs for c in emit.call_args_list if c.kwargs["label"] == "Waiting to retry…"]
        self.assertEqual(waiting["detail"], "timeout")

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

    def test_allocation_timeout_reports_only_confirmed_cleanup_information(self):
        async def supervise(unconfirmed):
            stdout = asyncio.StreamReader()

            def cancel(signum):
                self.assertEqual(signum, signal.SIGINT)
                if unconfirmed:
                    stdout.feed_data(worker_event)
                stdout.feed_eof()

            async def wait():
                return 130

            worker_event = b'{"error":"Release not verified.","unconfirmed":true}\n'
            proc = SimpleNamespace(stdout=stdout, send_signal=cancel, wait=wait)
            diagnostics = []
            status = await allocation.supervise(proc, allocation.AllocationLabel(),
                                                diagnostics,
                                                Mock(side_effect=AssertionError("worker exited cleanly")),
                                                debug=False, budget=0)
            return status, diagnostics

        for unconfirmed in (False, True):
            with self.subTest(unconfirmed=unconfirmed):
                status, diagnostics = asyncio.run(supervise(unconfirmed))
                self.assertEqual(status, 124)
                self.assertEqual([label for label, _ in diagnostics],
                                 (["VM status unconfirmed"] if unconfirmed else []) + ["VM creation timed out"])
                self.assertNotIn(allocation.CHECK, str(diagnostics))

    def test_signal_during_allocation_timeout_does_not_restart_reconciliation(self):
        async def exercise():
            interrupted = asyncio.Event()
            proc = SimpleNamespace(
                stdout=asyncio.StreamReader(), send_signal=Mock(side_effect=lambda _: interrupted.set()),
                wait=unittest.mock.AsyncMock(return_value=130),
            )
            cleanup = asyncio.create_task(allocation.supervise(
                proc, allocation.AllocationLabel(), [], Mock(), debug=False, budget=0,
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

    def test_changed_grant_must_still_see_the_exact_vm_before_stopping(self):
        for visible in (True, False):
            with self.subTest(visible=visible):
                backend = Mock()
                backend.assignments.return_value = {"own-vm" if visible else "unrelated-vm"}
                with (patch.object(worker.sys, "argv", ["worker", "--stop", "own-vm"]),
                      patch.object(worker.sys, "stdin", io.StringIO("a" * 64)),
                      patch.object(worker, "connect", return_value=(None, None)),
                      patch.object(worker, "release_grant", return_value="b" * 64),
                      patch.object(worker, "Allocation", return_value=backend)):
                    self.assertEqual(worker.main(), 0 if visible else worker.STOP_NOT_VISIBLE)
                if visible:
                    backend.stop.assert_called_once_with("own-vm", timeout=10)
                else:
                    backend.stop.assert_not_called()

    def test_missing_release_grant_requires_positive_assignment(self):
        backend = Mock()
        with (patch.object(worker.sys, "argv", ["worker", "--stop", "own-vm"]),
              patch.object(worker.sys, "stdin", io.StringIO("")),
              patch.object(worker, "connect", return_value=(None, None)),
              patch.object(worker, "Allocation", return_value=backend)):
            backend.assignments.return_value = {"unrelated-vm"}
            self.assertEqual(worker.main(), worker.STOP_NOT_VISIBLE)
            backend.stop.assert_not_called()
            worker.sys.stdin.seek(0)
            backend.assignments.return_value = {"own-vm"}
            self.assertEqual(worker.main(), 0)
            backend.stop.assert_called_once_with("own-vm", timeout=10)
            self.assertEqual(backend.assignments.call_count, 2)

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
              patch.object(backend, "lookup") as lookup, patch.object(worker, "emit") as emit):
            backend.cleanup()
        lookup.assert_not_called()
        self.assertIn("no identified VM could be stopped", emit.call_args.kwargs["error"])

    def test_cleanup_is_armed_before_reporting_a_failed_post(self):
        backend = Mock()
        backend.run.side_effect = worker.Failure("POST timed out")
        argv = ["worker", "/unused/sessions.json", "test", "NONE", "DEFAULT", "0", "1", "0", "120", "10"]
        observed = []

        def report(**event):
            if "error" in event:
                observed.append(handler.call_args.args)

        with (patch.object(worker.sys, "argv", argv), patch.object(worker, "connect", return_value=(None, None)),
              patch.object(worker, "Allocation", return_value=backend), patch.object(worker, "signal") as handler,
              patch.object(worker, "emit", side_effect=report)):
            self.assertEqual(worker.main(), 1)
        self.assertEqual(observed, [(signal.SIGINT, signal.SIG_IGN)])
        backend.cleanup.assert_called_once()

    def test_session_store_is_private_and_accepts_numeric_string_ttl(self):
        backend = worker.Allocation(None, "NONE", "DEFAULT", False)
        backend.endpoint = "only-test-vm"
        info = dict(url="https://test.colab.dev/", token="proxy-fixture", tokenExpiresInSeconds="3600")
        with tempfile.TemporaryDirectory() as tmp:
            store = Path(tmp) / "sessions.json"
            worker.save_session(store, "only-test-session", {"runtimeProxyInfo": info}, backend)
            self.assertEqual(store.stat().st_mode & 0o777, 0o600)
            self.assertEqual(json.loads(store.read_text())["only-test-session"]["endpoint"], "only-test-vm")

    def test_signal_during_start_failure_reporting_preserves_status(self):
        for signum in (signal.SIGTERM, signal.SIGHUP):
            with self.subTest(signum=signum):
                def report(message):
                    if "Could not start session" in message:
                        os.kill(os.getpid(), signum)

                with (patch.object(cli, "allocate", side_effect=OSError("initialization failed")),
                      patch.object(cli, "cancel_footer", return_value="[cancelled]"),
                      patch.object(cli, "write_diagnostic_async", side_effect=report)):
                    self.assertEqual(cli.execute(SimpleNamespace(debug=False), ["true"], {}, None, None,
                                                 (), {}, False, False, Path("/nonexistent")), 128 + signum)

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


class InstalledCLI(unittest.TestCase):
    def run_cli(self, mode, tmp, debug=False, *, stderr=subprocess.PIPE):
        fake_colab(Path(tmp))
        env = dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", XDG_CONFIG_HOME=tmp, TEST_ALLOCATION=mode,
                   TEST_ALLOCATION_READY=str(Path(tmp) / "ready"))
        flags = ["--debug"] if debug else []
        return subprocess.Popen([which("oncolab"), *flags, "--", "true"], env=env, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=stderr, text=True)

    def test_noninteractive_login_fails_with_instruction(self):
        with tempfile.TemporaryDirectory() as tmp, self.run_cli("login", tmp) as proc:
            out, err = proc.communicate(timeout=8)
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(out, "")
            self.assertIn("Run 'colab sessions'", err)
            self.assertNotIn("Traceback", err)

    def test_allocator_crash_is_actionable_without_raw_traceback(self):
        for debug in (False, True):
            with tempfile.TemporaryDirectory() as tmp, self.run_cli("crash", tmp, debug) as proc:
                out, err = proc.communicate(timeout=8)
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(out, "")
                self.assertIn("The Colab allocator exited unexpectedly", err)
                self.assertNotIn("Traceback", err)
                self.assertNotIn("secret-token", err)
                self.assertEqual("auth.py:12 in open_session" in err, debug)

    def test_unconfirmed_vm_reports_one_actionable_outcome_without_color_to_pipe(self):
        with tempfile.TemporaryDirectory() as tmp, self.run_cli("unconfirmed", tmp) as proc:
            out, err = proc.communicate(timeout=8)
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(out, "")
            self.assertEqual(err, "[VM creation unconfirmed] HTTP 503: Colab service unavailable. "
                                  "Could not confirm allocation; check 'colab sessions'.\n")

    def test_server_holdoff_uses_compact_duration_in_final_error(self):
        with tempfile.TemporaryDirectory() as tmp, self.run_cli("holdoff", tmp) as proc:
            out, err = proc.communicate(timeout=8)
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(out, "")
            self.assertEqual(err, "[VM creation failed] HTTP 429: Colab is rate limiting requests; retry after 1.1d\n")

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

    def test_catchable_signals_during_backoff_exit_promptly(self):
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            with self.subTest(number=number), tempfile.TemporaryDirectory() as tmp, self.run_cli("cancel", tmp) as proc:
                try:
                    ready = Path(tmp) / "ready"
                    deadline = time.monotonic() + 8
                    while not ready.exists() and time.monotonic() < deadline:
                        time.sleep(.02)
                    self.assertTrue(ready.is_file())
                    proc.send_signal(number)
                    out, err = proc.communicate(timeout=5)
                    self.assertEqual(proc.returncode, 128 + number)
                    self.assertEqual(out, "")
                    self.assertEqual(err, "[cancelled]\n")
                finally:
                    if proc.poll() is None:
                        proc.kill()


    def test_closed_diagnostic_pipe_does_not_strand_allocator(self):
        with tempfile.TemporaryDirectory() as tmp, self.run_cli("cancel", tmp) as proc:
            proc.stderr.close()
            ready = Path(tmp) / "ready"
            try:
                deadline = time.monotonic() + 8
                while not ready.exists() and time.monotonic() < deadline:
                    time.sleep(.02)
                self.assertTrue(ready.is_file())
                proc.send_signal(signal.SIGINT)
                self.assertEqual(proc.wait(timeout=5), 130)
            finally:
                if proc.poll() is None:
                    proc.kill()


    def test_full_diagnostic_pipe_does_not_hold_failed_allocator(self):
        reader, writer = os.pipe()
        try:
            os.set_blocking(writer, False)
            with self.assertRaises(BlockingIOError):
                while True:
                    os.write(writer, b"x" * 4096)
            os.set_blocking(writer, True)
            with tempfile.TemporaryDirectory() as tmp, self.run_cli("login", tmp, stderr=writer) as proc:
                try:
                    self.assertEqual(proc.wait(timeout=5), 1)
                finally:
                    if proc.poll() is None:
                        proc.kill()
        finally:
            os.close(reader)
            os.close(writer)
