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
from oncolab import allocation, allocation_worker as worker, cli


class NetworkException(Exception):
    pass
class RefreshError(Exception):
    retryable = True
exceptions = SimpleNamespace(RefreshError=RefreshError, TransportError=NetworkException)
class TruncatedResponse(Exception):
    pass
class CertificateError(ConnectionError):
    pass
class ProxyError(ConnectionError):
    pass
class ConnectTimeout(ConnectionError, TimeoutError):
    pass


class ReadTimeout(TimeoutError):
    pass


requests = SimpleNamespace(Timeout=TimeoutError, ConnectTimeout=ConnectTimeout, ConnectionError=ConnectionError,
                           ChunkedEncodingError=TruncatedResponse, ProxyError=ProxyError,
                           SSLError=CertificateError)
TRANSPORT_MODULES = {"google.auth.exceptions": exceptions, "requests.exceptions": requests}


class Protocol(unittest.TestCase):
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
        with patch.dict(sys.modules, TRANSPORT_MODULES):
            session = Mock()
            session.request.side_effect = [
                SimpleNamespace(status_code=503, headers={"Retry-After": "9"}),
                SimpleNamespace(status_code=400, headers={}),
                TimeoutError(),
                TruncatedResponse(),
                CertificateError("certificate verify failed"),
                ProxyError("Tunnel connection failed: 407 Proxy Authentication Required"),
                RefreshError("temporary identity backend error"),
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

            with self.assertRaisesRegex(worker.Failure, "sign-in service is temporarily unavailable") as refusal:
                backend.request("GET", "/assign")
            self.assertTrue(refusal.exception.retry)

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_connect_timeout_can_retry_allocation_post(self):
        session = Mock()
        token = SimpleNamespace(status_code=200, text='{"token":"assignment"}')
        assigned = SimpleNamespace(status_code=200, text='{"endpoint":"own-vm"}')
        session.request.side_effect = [token, ConnectTimeout(), token, assigned]
        backend = worker.Allocation(session, "NONE", "DEFAULT", False)
        with patch.object(worker, "emit"), patch.object(worker, "sleep"):
            self.assertEqual(backend.run(2), {"endpoint": "own-vm"})
        self.assertEqual([call.args[0] for call in session.request.call_args_list],
                         ["GET", "POST", "GET", "POST"])

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_ambiguous_create_response_polls_same_id_without_reposting(self):
        for response, delay in (
            (ReadTimeout(), 1),
            (SimpleNamespace(status_code=500, text="", headers={"Retry-After": "9"}), 9),
            (SimpleNamespace(status_code=200, text="{", headers={"Retry-After": "60"}), 60),
            (SimpleNamespace(status_code=200, text="{}", headers={"Retry-After": "4"}), 4),
            (SimpleNamespace(status_code=200, text='{"endpoint":"not/a/vm"}', headers={}), 1),
        ):
            with self.subTest(response=response):
                session = Mock()
                token = SimpleNamespace(status_code=200, text='{"token":"assignment"}')
                pending = SimpleNamespace(status_code=200, text='{"token":"another token"}')
                assigned = SimpleNamespace(status_code=200, text='{"endpoint":"own-vm"}')
                session.request.side_effect = [token, response, pending, assigned]
                backend = worker.Allocation(session, "A100", "GPU", True)
                with patch.object(worker, "emit") as emit, patch.object(worker, "sleep") as sleep:
                    self.assertEqual(backend.run(3), {"endpoint": "own-vm"})
                calls = session.request.call_args_list
                self.assertEqual([c.args for c in calls],
                                 [(method, worker.API + "/assign") for method in ("GET", "POST", "GET", "GET")])
                self.assertEqual({c.kwargs["params"]["nbh"] for c in calls}, {backend.params["nbh"]})
                self.assertTrue(all(c.kwargs["params"]["shape"] == "hm" for c in calls))
                self.assertEqual([c.args[0] for c in sleep.call_args_list], [delay, 2])
                if isinstance(response, ReadTimeout):
                    details = [c.kwargs["detail"] for c in emit.call_args_list
                               if c.kwargs["label"] == "Waiting to retry…"]
                    self.assertEqual(details, ["time out", "checking the previous allocation"])

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_assign_lookup_500_is_retryable_before_and_after_post(self):
        session = Mock()
        unavailable = SimpleNamespace(status_code=500, headers={})
        token = SimpleNamespace(status_code=200, text='{"token":"assignment"}')
        assigned = SimpleNamespace(status_code=200, text='{"endpoint":"own-vm"}')
        session.request.side_effect = [unavailable, token, unavailable, unavailable, assigned]
        backend = worker.Allocation(session, "NONE", "DEFAULT", False)
        with patch.object(worker, "emit"), patch.object(worker, "sleep"):
            self.assertEqual(backend.run(4), {"endpoint": "own-vm"})
        calls = session.request.call_args_list
        self.assertEqual([c.args[0] for c in calls], ["GET", "GET", "POST", "GET", "GET"])
        self.assertEqual({c.kwargs["params"]["nbh"] for c in calls}, {backend.params["nbh"]})

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_write_session_only_retries_definitely_unsent_create(self):
        class MaxRetryError(Exception):
            def __init__(self, reason):
                self.reason = reason

        class NewConnectionError(Exception):
            pass

        connect_error = ConnectionError(MaxRetryError(NewConnectionError()))
        broken_connection = ConnectionError(MaxRetryError(ConnectionResetError()))
        for mode, error, proxied, may_resend in (
            ("auth timeout", TimeoutError(), False, True),
            ("wire timeout", TimeoutError(), False, False),
            ("direct connect", connect_error, False, True),
            ("proxied connect", connect_error, True, False),
            ("broken connection", broken_connection, False, False),
        ):
            with self.subTest(mode=mode):
                wire_tokens = []
                assigned = SimpleNamespace(status_code=200, text='{"endpoint":"own-vm"}')

                class AuthorizedSession:
                    def __init__(self, credentials, max_refresh_attempts):
                        self.fail_first = True

                    def request(self, method, url, *, headers, **kwargs):
                        fail, self.fail_first = self.fail_first, False
                        if fail and mode == "auth timeout":
                            raise error
                        request = SimpleNamespace(method=method, url=url + "?authuser=0", headers=headers)
                        proxies = {"https": "http://fixture-proxy"} if proxied else {}
                        return self.send(request, proxies=proxies, fail=fail)

                    def send(self, request, *, proxies, fail):
                        if fail and mode == "direct connect":
                            raise error
                        wire_tokens.append(request.headers["X-Goog-Colab-Token"])
                        if fail:
                            raise error
                        return assigned

                reader = Mock(credentials=object())
                first = SimpleNamespace(status_code=200, text='{"token":"first"}')
                fresh = SimpleNamespace(status_code=200, text='{"token":"fresh"}')
                reader.request.side_effect = [first, fresh if may_resend else assigned]
                auth = SimpleNamespace(_run_remote_flow=Mock(), get_credentials=lambda: reader)
                modules = {
                    "colab_cli": SimpleNamespace(auth=auth),
                    "google.auth.transport.requests": SimpleNamespace(AuthorizedSession=AuthorizedSession),
                    "requests.utils": SimpleNamespace(select_proxy=lambda url, proxies: proxies.get("https")),
                    "urllib3.exceptions": SimpleNamespace(MaxRetryError=MaxRetryError, NewConnectionError=NewConnectionError),
                }
                with patch.dict(sys.modules, modules):
                    backend = worker.Allocation(None, "NONE", "DEFAULT", False, authenticate=worker.connect)
                    with patch.object(worker, "emit"), patch.object(worker, "sleep"):
                        self.assertEqual(backend.run(2), {"endpoint": "own-vm"})
                self.assertEqual(wire_tokens, ["fresh"] if may_resend else ["first"])

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_oauth_failure_before_create_post_uses_a_fresh_token(self):
        for error in (RefreshError(), NetworkException()):
            with self.subTest(error=type(error).__name__):
                read, write = Mock(), Mock()
                read.request.side_effect = [
                    SimpleNamespace(status_code=200, text='{"token":"first"}'),
                    SimpleNamespace(status_code=200, text='{"token":"fresh"}'),
                ]
                write.request.side_effect = [
                    error, SimpleNamespace(status_code=200, text='{"endpoint":"own-vm"}'),
                ]
                backend = worker.Allocation(read, "NONE", "DEFAULT", False, write_session=write)
                with patch.object(worker, "emit"), patch.object(worker, "sleep"):
                    self.assertEqual(backend.run(2), {"endpoint": "own-vm"})
                self.assertEqual([c.kwargs["headers"]["X-Goog-Colab-Token"] for c in write.request.call_args_list],
                                 ["first", "fresh"])

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_fatal_oauth_transport_errors_do_not_retry_create_post(self):
        for cause, hint in (
            (CertificateError(), "trusted certificates"),
            (ProxyError("Tunnel connection failed: 407 Proxy Authentication Required"), "proxy requires authentication"),
        ):
            with self.subTest(cause=type(cause).__name__):
                wrapped = NetworkException()
                wrapped.__cause__ = cause
                read, write = Mock(), Mock()
                read.request.return_value = SimpleNamespace(status_code=200, text='{"token":"first"}')
                write.request.side_effect = wrapped
                backend = worker.Allocation(read, "NONE", "DEFAULT", False, write_session=write)
                with (patch.object(worker, "emit"), patch.object(worker, "sleep") as sleep,
                      self.assertRaisesRegex(worker.Failure, hint)):
                    backend.run(2)
                write.request.assert_called_once()
                sleep.assert_not_called()
                self.assertFalse(backend.uncertain)

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_cleanup_recovers_transient_stop_failures_without_replaying_unknown_post(self):
        token = SimpleNamespace(status_code=200, text='{"token":"release"}')
        stopped = SimpleNamespace(status_code=200, text='{}')
        absent = SimpleNamespace(status_code=200, text='{"assignments":[]}')
        unavailable = SimpleNamespace(status_code=503, headers={"Retry-After": "1"})
        for initial, methods in (
            ([unavailable, token, stopped], ["GET", "GET", "POST"]),
            ([token, ConnectTimeout(), token, stopped], ["GET", "POST", "GET", "POST"]),
            ([token, unavailable], ["GET", "POST"]),
        ):
            with self.subTest(methods=methods):
                session = Mock()
                session.request.side_effect = [*initial, absent]
                backend = worker.Allocation(session, "NONE", "DEFAULT", False)
                backend.endpoint = "own-vm"
                with patch.object(worker, "emit"), patch.object(worker, "sleep"):
                    backend.cleanup()
                self.assertEqual([call.args[0] for call in session.request.call_args_list], [*methods, "GET"])
                self.assertTrue(session.request.call_args.args[1].endswith("/assignments"))

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_cleanup_checks_assignments_after_unassign_read_timeout(self):
        session = Mock()
        session.request.side_effect = [
            SimpleNamespace(status_code=200, text='{"token":"release"}'), ReadTimeout(),
            SimpleNamespace(status_code=200, text='{"assignments":[]}'),
        ]
        backend = worker.Allocation(session, "NONE", "DEFAULT", False)
        backend.endpoint = "own-vm"
        with patch.object(worker, "emit"):
            backend.cleanup()
        self.assertEqual([(c.args[0], c.args[1].removeprefix(worker.API))
                          for c in session.request.call_args_list],
                         [("GET", "/unassign/own-vm"), ("POST", "/unassign/own-vm"), ("GET", "/assignments")])

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_cleanup_checks_assignments_after_404_without_retrying_stop(self):
        for phase, headers in (("GET", {}), ("GET", {"Retry-After": "9999999999999"}), ("POST", {})):
            with self.subTest(phase=phase, headers=headers):
                session = Mock()
                path = worker.API + "/unassign/own-vm"
                calls = [("GET", path)]
                responses = []
                if phase == "POST":
                    responses.append(SimpleNamespace(status_code=200, text='{"token":"release"}'))
                    calls.append(("POST", path))
                session.request.side_effect = [
                    *responses, SimpleNamespace(status_code=404, headers=headers),
                    SimpleNamespace(status_code=200, text='{"assignments":[]}'),
                ]
                backend = worker.Allocation(session, "NONE", "DEFAULT", False)
                backend.endpoint = "own-vm"
                with patch.object(worker, "emit"):
                    backend.cleanup()
                self.assertEqual([c.args for c in session.request.call_args_list],
                                 [*calls, ("GET", worker.API + "/assignments")])

    @patch.dict(sys.modules, TRANSPORT_MODULES)
    def test_release_verification_retries_within_deadline(self):
        for status, delay in ((500, 1), (503, 2), (429, 1), (429, 9)):
            with self.subTest(status=status, retry_after=delay):
                session = Mock()
                session.request.side_effect = [
                    SimpleNamespace(status_code=status, headers={"Retry-After": str(delay)}),
                    SimpleNamespace(status_code=200, text='{"assignments":[]}'),
                ]
                backend = worker.Allocation(session, "NONE", "DEFAULT", False)
                clock = 100

                def advance(seconds):
                    nonlocal clock
                    clock += seconds

                can_retry = delay < 6
                with (patch.object(worker, "monotonic", side_effect=lambda: clock),
                      patch.object(worker, "sleep", side_effect=advance)):
                    self.assertEqual(backend.wait_for_release("own-vm", 6), can_retry)
                self.assertEqual(clock, 100 + delay if can_retry else 100)
                self.assertEqual([c.args for c in session.request.call_args_list],
                                 [("GET", worker.API + "/assignments")] * (2 if can_retry else 1))

    def test_invalid_assignment_endpoint_does_not_confirm_release(self):
        for endpoint in ("own-vm\n", " "):
            with self.subTest(endpoint=endpoint):
                backend = worker.Allocation(None, "NONE", "DEFAULT", False)
                with patch.object(backend, "request", return_value={"assignments": [{"endpoint": endpoint}]}):
                    with self.assertRaisesRegex(worker.Failure, "invalid assignment list"):
                        backend.wait_for_release("own-vm", 1)

    def test_release_probe_distinguishes_assigned_from_unverified(self):
        for response, expected in (
            ({"assignments": [{"endpoint": "own-vm"}]}, False),
            (worker.Failure("unavailable", retry=True), None),
        ):
            with self.subTest(response=response):
                backend = worker.Allocation(None, "NONE", "DEFAULT", False)
                replies = [response]
                with (patch.object(backend, "request", side_effect=replies),
                      patch.object(worker, "monotonic", side_effect=(0, 0, .6, 1)),
                      patch.object(worker, "sleep")):
                    self.assertIs(backend.wait_for_release("own-vm", 1, distinguish_active=True), expected)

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

    def test_cancellation_cleanup_releases_only_the_matching_vm(self):
        backend = worker.Allocation(None, "NONE", "DEFAULT", False)
        backend.uncertain = True
        with (patch.object(backend, "request", side_effect=[
            {"token": "not-visible"}, {"token": "still-not-visible"},
            {"endpoint": "own-vm"}, {"token": "release"}, {},
            {"assignments": [{"endpoint": "own-vm"}]}, {"assignments": [{"endpoint": "other-vm"}]},
        ]) as request, patch.object(worker, "emit"), patch.object(worker, "sleep")):
            backend.cleanup()
        self.assertEqual([c.args for c in request.call_args_list],
                         [("GET", "/assign")] * 3 + [("GET", "/unassign/own-vm"), ("POST", "/unassign/own-vm")]
                         + [("GET", "/assignments")] * 2)


    def test_stop_rejects_wrong_login_and_verifies_the_assignment_list(self):
        from io import StringIO

        session = SimpleNamespace(credentials=SimpleNamespace(refresh_token="fixture grant"))
        grant = worker.release_grant(session)
        for supplied, response, expected in (
            ("a" * 64, {"assignments": []}, 1),
            (grant, {}, 1),
            (grant, {"assignments": [{"endpoint": None}]}, 1),
            (grant, {"assignments": [{"endpoint": "different-vm"}]}, 0),
        ):
            with (self.subTest(supplied=supplied, response=response),
                  patch.object(sys, "argv", ["worker", "--stop", "vm"]),
                  patch.object(sys, "stdin", StringIO(supplied)),
                  patch.object(worker, "connect", return_value=(session, None)),
                  patch.object(worker.Allocation, "request", side_effect=[{"token": "stop"}, {}, response]) as request,
                  patch.object(worker, "emit")):
                self.assertEqual(worker.main(), expected)
                self.assertEqual([call.args for call in request.call_args_list],
                                 [("GET", "/unassign/vm"), ("POST", "/unassign/vm"), ("GET", "/assignments")]
                                 if supplied == grant else [])

    def test_cancellation_does_not_reconcile_before_server_holdoff(self):
        backend = worker.Allocation(None, "NONE", "DEFAULT", False)
        backend.uncertain = True
        backend.reconcile_after = 280
        with (patch.object(worker, "monotonic", return_value=100),
              patch.object(backend, "lookup") as lookup, patch.object(worker, "emit") as emit):
            backend.cleanup()
        lookup.assert_not_called()
        self.assertIn("did not confirm a VM ID", emit.call_args.kwargs["error"])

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

    def test_allocator_timeout_after_confirmed_stop_does_not_imply_unknown_vm(self):
        code = """
import signal, time
def stop(*args):
    print('{"released": true}', flush=True)
    raise SystemExit(130)
signal.signal(signal.SIGINT, stop)
print("ready", flush=True)
time.sleep(10)
"""
        with subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE,
                              start_new_session=True) as process:
            self.assertEqual(process.stdout.readline(), b"ready\n")
            diagnostics = []
            cancellation = allocation.Cancellation()
            try:
                status = allocation.supervise(process, allocation.AllocationLabel(), cancellation, diagnostics,
                                              debug=False, budget=.4)
            finally:
                cancellation.close()
                if process.poll() is None:
                    process.kill()
        self.assertEqual(status, 124)
        self.assertEqual(diagnostics, [
            ("VM creation timed out", "Colab confirmed that the allocated VM was stopped."),
        ])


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
                                  "Colab did not confirm a VM ID after reconciliation. No identified VM could be stopped.\n")

    def test_server_holdoff_uses_compact_duration_in_final_error(self):
        with tempfile.TemporaryDirectory() as tmp, self.run_cli("holdoff", tmp) as proc:
            out, err = proc.communicate(timeout=8)
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(out, "")
            self.assertEqual(err, "[VM creation failed] HTTP 429: Colab is rate limiting requests; retry after 1.1d\n")

    def test_sigint_during_backoff_exits_promptly(self):
        with tempfile.TemporaryDirectory() as tmp, self.run_cli("cancel", tmp) as proc:
            try:
                ready = Path(tmp) / "ready"
                deadline = time.monotonic() + 8
                while not ready.exists() and time.monotonic() < deadline:
                    time.sleep(.02)
                self.assertTrue(ready.is_file())
                proc.send_signal(signal.SIGINT)
                out, err = proc.communicate(timeout=5)
                self.assertEqual(proc.returncode, 130)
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
