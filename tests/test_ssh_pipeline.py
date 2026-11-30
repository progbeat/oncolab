from concurrent.futures import ThreadPoolExecutor
import errno
import inspect
import io
import json
import os
import pty
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from oncolab import ssh_pipeline
from oncolab.cli import call_command_ssh, embedded_gate
from oncolab.duration import format_duration
from oncolab.progress import SetupTimeline, completed_steps, display_label, progress, setup_summary_socket
from oncolab.ssh_pipeline import ARM_SETUP, COMMAND_GATE_READY, SETUP_ARMED, SETUP_LISTENING, cancelled_setup_frame, packet


DRIVE_FIXTURE = '''
import sys
from pathlib import Path
from oncolab import remote

root = Path(sys.argv[1]).parent
class FakeDrive(remote.DriveMounts):
    async def start(self):
        assert self.config.read_bytes() == b"private configuration"
        assert self.config.stat().st_mode & 0o077 == 0
        (root / "mount-started").touch()

    async def attach(self, mount):
        if (root / "block-mount").exists():
            (root / "mount-pending").touch()
            try:
                await remote.asyncio.Event().wait()
            finally:
                (root / "mount-cancelling").touch()
                while not (root / "allow-mount-finish").exists():
                    await remote.asyncio.sleep(.02)

    def close(self, *args, **kwargs):
        (root / "owner-cleaned").touch()
        return True

real = remote.command_result

async def run(argv, env=None, *args, **kwargs):
    if len(argv) > 2 and argv[-1] in (remote.FUSE, remote.RCLONE):
        assert env["SETUP_VALUE"] == "early"
        (root / "prerequisites").touch()
        return None
    result = await real(argv, env, *args, **kwargs)
    if 'Path("independent").touch()' in argv[-1]:
        # The script's own marker appears before its process exits.
        (root / "independent-finished").touch()
    return result

accept = remote.SetupGate.accept
async def tracked_accept(self):
    if (root / "hold-accept").exists():
        await remote.asyncio.Event().wait()
    await accept(self)
    (root / "control-attached").touch()

remote.SetupGate.accept = tracked_accept
remote.DriveMounts = FakeDrive
remote.command_result = run
def unassign():
    if (root / "fail-release").exists():
        raise OSError("unassign unavailable")
    with (root / "unassigned").open("ab") as requests:
        requests.write(b"stop\\n")

send_setup_diag = remote.send_setup_diag
def diagnosed(gate, data):
    if (root / "block-diagnostics").exists():
        (root / "sending-diagnostics").touch()
        send_setup_diag(gate, b"x" * (2 * 1024 * 1024))
    send_setup_diag(gate, data)
remote.send_setup_diag = diagnosed
remote.unassign = unassign
raise SystemExit(remote.main())
'''


def wait_file(path):
    deadline = time.monotonic() + 8
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(.02)
    if not path.exists():
        raise AssertionError(f"{path.name} did not appear")


class ParallelSSH(unittest.TestCase):
    def test_command_trampoline_restores_default_sigpipe(self):
        read_fd, write_fd = os.pipe()
        with os.fdopen(write_fd, "wb") as admission:
            admission.write(packet("/", {"PATH": os.defpath}, False))
        try:
            result = subprocess.run(
                [sys.executable, "-I", "-S", "-c", ssh_pipeline.COMMAND_ENTRY, str(read_fd),
                 "/bin/sh", "-c", "kill -PIPE $$; echo survived"],
                pass_fds=(read_fd,), capture_output=True, timeout=5,
            )
        finally:
            os.close(read_fd)
        self.assertEqual((result.returncode, result.stdout), (-signal.SIGPIPE, b""))

    def test_owner_sends_only_one_cancel_when_start_is_in_flight(self):
        for interrupt_on_receive in (False, True):
            gate = Mock(command_admitted=False)
            child, stop = Mock(), Mock()
            interrupted = not interrupt_on_receive

            def received(*args):
                nonlocal interrupted
                if receive.call_count > 1:
                    return ["exit", 130]
                interrupted = True
                return ["started", [123, True]]

            with (self.subTest(interrupt_on_receive=interrupt_on_receive),
                  patch.object(ssh_pipeline, "receive", side_effect=received) as receive,
                  patch.object(ssh_pipeline, "CommandHandle", return_value=child)):
                self.assertEqual(ssh_pipeline.SetupGate.receive_status(gate, lambda: signal.SIGINT if interrupted else 0,
                                                                       on_cancel=stop),
                                 130)
                stop.assert_called_once_with()
                gate.send.assert_called_once_with("cancel")
                self.assertFalse(gate.command_admitted)
                child.close.assert_called_once()

    @unittest.skipUnless(sys.platform == "linux", "setup owner identity uses Linux pidfds")
    def test_signal_owner_rejects_a_reused_pid(self):
        pid = os.getpid()
        start = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(signal, "pidfd_send_signal") as send):
            path = Path(tmp) / "control.sock"
            identity = path.with_name("owner")
            identity.write_text(f"{pid} {int(start) + 1}")
            with self.assertRaises(ProcessLookupError):
                ssh_pipeline.signal_owner(path, signal.SIGINT)
            send.assert_not_called()
            identity.write_text(f"{pid} {start}")
            ssh_pipeline.signal_owner(path, signal.SIGINT)
            send.assert_called_once()
            self.assertEqual(send.call_args.args[1], signal.SIGINT)

    def test_gate_relays_interrupt_between_setup_and_payload(self):
        render = Mock(return_value=([], ["run", "/", {}, {}, {}]))
        with (patch.object(ssh_pipeline.socket, "socket") as socket_factory,
              patch.object(ssh_pipeline, "expand_profile_env", side_effect=KeyboardInterrupt),
              patch.object(ssh_pipeline, "pipeline_stderr"),
              patch.object(ssh_pipeline, "signal_owner") as interrupt,
              patch.object(ssh_pipeline, "receive_cleanup", return_value=130)):
            peer = socket_factory.return_value.__enter__.return_value
            self.assertEqual(ssh_pipeline.command_gate("/unused", {}, False, ["true"], render, Mock()), 130)
        interrupt.assert_called_once_with("/unused", signal.SIGINT)
        peer.sendall.assert_not_called()

    def test_second_gate_interrupt_during_signal_relay_abandons_wait(self):
        render = Mock(return_value=([], ["run", "/", {}, {}, {}]))
        with (patch.object(sys, "argv", ["gate", "/socket", "0", '{"cleanup_timeout":120}', "cmd"]),
              patch.object(ssh_pipeline.socket, "socket"),
              patch.object(ssh_pipeline, "gated_command", side_effect=KeyboardInterrupt),
              patch.object(ssh_pipeline, "signal_owner", side_effect=KeyboardInterrupt),
              patch.object(ssh_pipeline, "pipeline_stderr"),
              patch.object(ssh_pipeline, "announce_gate_cleanup") as notice):
            self.assertEqual(ssh_pipeline.command_gate_main(render), 130)
        self.assertEqual(notice.call_count, 1)

    def test_first_pty_interrupt_after_payload_keeps_actual_status(self):
        render = Mock(return_value=([], ["run", "/", {}, {}, {}]))

        def finish(*_, on_finished=None, **__):
            if on_finished is not None:
                on_finished(23)
            signal.raise_signal(signal.SIGINT)
            return 23

        with (patch.object(sys, "argv", ["gate", "/socket", "0", '{"cleanup_timeout":120}', "cmd"]),
              patch.object(ssh_pipeline.sys, "stdin", Mock(isatty=Mock(return_value=True))),
              patch.object(ssh_pipeline.socket, "socket") as factory,
              patch.object(ssh_pipeline, "gated_command", side_effect=finish),
              patch.object(ssh_pipeline, "signal_owner") as signal_owner,
              patch.object(ssh_pipeline, "receive", return_value=["status", 23])):
            self.assertEqual(ssh_pipeline.command_gate_main(render), 23)
        factory.return_value.__enter__.return_value.sendall.assert_called_once_with(packet("exit", 23))
        signal_owner.assert_not_called()

    def test_non_pty_cleanup_interrupt_does_not_relay_a_setup_signal(self):
        with (patch.object(sys, "argv", ["gate", "/socket", "0", '{"cleanup_timeout":120}', "cmd"]),
              patch.object(ssh_pipeline.sys, "stdin", Mock(isatty=Mock(return_value=False))),
              patch.object(ssh_pipeline.socket, "socket"),
              patch.object(ssh_pipeline, "gated_command", return_value=0),
              patch.object(ssh_pipeline, "receive_cleanup", side_effect=KeyboardInterrupt),
              patch.object(ssh_pipeline, "pipeline_stderr"),
              patch.object(ssh_pipeline, "signal_owner") as relay):
            render = Mock(return_value=([], ["run", "/", {}, {}, {}]))
            self.assertEqual(ssh_pipeline.command_gate_main(render), 130)
        relay.assert_not_called()

    def test_pty_gate_waits_after_first_cleanup_interrupt_only(self):
        for payload_status, interrupts, result in ((0, 1, 0), (0, 2, 130), (130, 1, 130)):
            responses = iter([None] * interrupts + [["status", payload_status]])

            def receive_frame(*_):
                frame = next(responses)
                if frame is None:
                    signal.raise_signal(signal.SIGINT)
                return frame

            with (self.subTest(payload_status=payload_status, interrupts=interrupts),
                  patch.object(ssh_pipeline.sys, "stdin", Mock(isatty=Mock(return_value=True))),
                  patch.object(ssh_pipeline.sys, "argv",
                               ["gate", "/socket", "0", '{"cleanup_timeout":120}', "cmd"]),
                  patch.object(ssh_pipeline.socket, "socket"),
                  patch.object(ssh_pipeline, "gated_command", return_value=payload_status),
                  patch.object(ssh_pipeline, "pipeline_stderr"),
                  patch.object(ssh_pipeline, "announce_gate_cleanup") as notice,
                  patch.object(ssh_pipeline, "receive", side_effect=receive_frame) as receive):
                render = Mock(return_value=([], ["run", "/", {}, {}, {}]))
                self.assertEqual(ssh_pipeline.command_gate_main(render), result)
                self.assertEqual(receive.call_count, 2 if payload_status == 0 else 1)
                self.assertEqual(notice.call_count, int(result == 130))

    def test_second_interrupt_around_payload_exit_abandons_wait(self):
        with (patch.object(sys, "argv", ["gate", "/socket", "0", '{"cleanup_timeout":120}', "cmd"]),
              patch.object(ssh_pipeline.socket, "socket") as factory,
              patch.object(ssh_pipeline, "gated_command", return_value=130),
              patch.object(ssh_pipeline, "signal_owner") as relay,
              patch.object(ssh_pipeline, "pipeline_stderr"),
              patch.object(ssh_pipeline, "announce_gate_cleanup") as notice):
            factory.return_value.__enter__.return_value.sendall.side_effect = KeyboardInterrupt
            render = Mock(return_value=([], ["run", "/", {}, {}, {}]))
            self.assertEqual(ssh_pipeline.command_gate_main(render), 130)
        relay.assert_not_called()
        notice.assert_called_once()

    def test_first_cleanup_interrupt_waits_for_the_same_diagnostic_write(self):
        peer, written = Mock(), Mock(wait=Mock(side_effect=[False, True]))

        def start_write():
            signal.raise_signal(signal.SIGINT)
            return written

        with (patch.object(ssh_pipeline, "Event", side_effect=start_write),
              patch.object(ssh_pipeline, "Thread") as writer,
              patch.object(ssh_pipeline, "receive",
                           side_effect=[["diag", "aGk="], ["end-diagnostics"], ["status", 0]])):
            self.assertEqual(ssh_pipeline.receive_cleanup(peer, bytearray(), interrupt_timeout=2), 0)
        writer.assert_called_once_with(target=ssh_pipeline.write_cleanup_diagnostic, args=(b"hi", written), daemon=True)
        self.assertEqual(written.wait.call_count, 2)
        peer.sendall.assert_called_once_with(packet("drained"))

    def test_second_cleanup_interrupt_while_writing_diagnostic_abandons_wait(self):
        def interrupt():
            signal.raise_signal(signal.SIGINT)
            return False

        peer = Mock()
        with (patch.object(ssh_pipeline, "Event", return_value=Mock(wait=Mock(side_effect=lambda _: interrupt()))),
              patch.object(ssh_pipeline, "Thread"),
              patch.object(ssh_pipeline, "receive", return_value=["diag", ""]),
              self.assertRaisesRegex(ssh_pipeline.CleanupAbandoned, "cancelled")):
            ssh_pipeline.receive_cleanup(peer, bytearray(), interrupt_timeout=2, interrupted=True)
        peer.sendall.assert_not_called()

    def test_cleanup_diagnostic_writer_retries_nonblocking_backpressure(self):
        source, sink = os.pipe()
        try:
            with (patch.object(ssh_pipeline.sys, "stderr", Mock(fileno=Mock(return_value=sink))),
                  patch.object(ssh_pipeline.os, "write", side_effect=[BlockingIOError, 2]) as write):
                done = ssh_pipeline.Event()
                ssh_pipeline.write_cleanup_diagnostic(b"hi", done)
            self.assertTrue(done.is_set())
            self.assertEqual([bytes(c.args[1]) for c in write.call_args_list], [b"hi", b"hi"])
        finally:
            os.close(source)
            os.close(sink)

    def test_interrupted_cleanup_diagnostics_respect_a_full_pty_deadline(self):
        master, slave = pty.openpty()
        try:
            os.set_blocking(slave, False)
            with self.assertRaises(BlockingIOError):
                while True:
                    os.write(slave, b"x" * 4096)
            os.set_blocking(slave, True)
            with (patch.object(ssh_pipeline.sys, "stderr", Mock(fileno=Mock(return_value=slave))),
                  self.assertRaisesRegex(ssh_pipeline.CleanupAbandoned, "Cleanup wait timed out")):
                ssh_pipeline.pipeline_stderr(b"pending teardown", deadline=time.monotonic() + .05)
            self.assertTrue(os.get_blocking(slave))
        finally:
            os.close(master)
            os.close(slave)

    def test_pty_cleanup_wait_does_not_extend_grace_after_diagnostics(self):
        with (patch.object(ssh_pipeline.time, "monotonic", side_effect=[100, 100, 102]),
              patch.object(ssh_pipeline, "receive", return_value=["diag", ""]),
              patch.object(ssh_pipeline, "pipeline_stderr"),
              self.assertRaisesRegex(ssh_pipeline.CleanupAbandoned, "Cleanup wait timed out")):
            ssh_pipeline.receive_cleanup(Mock(), bytearray(), interrupt_timeout=2, interrupted=True)

    def test_gate_relays_setup_only_interrupt_to_the_release_owner(self):
        for render, before_connect in (
            (Mock(side_effect=KeyboardInterrupt), False),
            (Mock(return_value=([], ["failed"])), False),
            (Mock(), True),
        ):
            with (self.subTest(render=render.side_effect, before_connect=before_connect),
                  patch.object(sys, "argv", ["gate", "/socket", "0", '{"cleanup_timeout":120}', "cmd"]),
                  patch.object(ssh_pipeline.sys, "stdin", Mock(isatty=Mock(return_value=True))),
                  patch.object(ssh_pipeline.socket, "socket") as socket_factory,
                  patch.object(ssh_pipeline, "pipeline_stderr"),
                  patch.object(ssh_pipeline, "signal_owner") as relay,
                  patch.object(ssh_pipeline, "receive",
                               side_effect=([KeyboardInterrupt] if render.side_effect is None and not before_connect
                                            else []) + [["status", 130]])):
                if before_connect:
                    socket_factory.return_value.__enter__.return_value.connect.side_effect = KeyboardInterrupt
                self.assertEqual(ssh_pipeline.command_gate_main(render), 130)
            relay.assert_called_once_with("/socket", signal.SIGINT)

    def test_launch_env_error_keeps_setup_only_cancel_semantics(self):
        render = Mock(return_value=([], ["run", "/", {}, {}, {"VALUE": "${ONCOLAB_TEST_UNSET}"}]))
        events = iter((signal.SIGINT, 130))

        def read(*_):
            status = next(events)
            if status == signal.SIGINT:
                signal.raise_signal(status)
                return ["status", 1]
            return ["status", status]

        with (patch.object(ssh_pipeline.sys, "stdin", Mock(isatty=Mock(return_value=True))),
              patch.dict(os.environ, clear=True), patch.object(ssh_pipeline.socket, "socket") as factory,
              patch.object(ssh_pipeline, "pipeline_stderr"), patch.object(ssh_pipeline, "signal_owner") as relay,
              patch.object(ssh_pipeline, "receive", side_effect=read)):
            self.assertEqual(ssh_pipeline.command_gate("/unused", {"cleanup_timeout": 120}, False,
                                                       ["true"], render, Mock()), 130)
        factory.return_value.__enter__.return_value.sendall.assert_called_once_with(packet("exit", 1))
        relay.assert_called_once_with("/unused", signal.SIGINT)

    def test_gate_interrupt_before_admission_does_not_wait_for_stopped_vm(self):
        render = Mock(return_value=([], ["run", "/", {}, {}, {}]))
        with (patch.object(ssh_pipeline.socket, "socket"),
              patch.object(ssh_pipeline, "pipeline_stderr"),
              patch.object(ssh_pipeline, "gated_command", side_effect=KeyboardInterrupt),
              patch.object(ssh_pipeline, "signal_owner") as relay,
              patch.object(ssh_pipeline, "announce_gate_cleanup") as notice,
              patch.object(ssh_pipeline, "receive_cleanup", side_effect=ConnectionError("VM stopped")) as wait):
            self.assertEqual(ssh_pipeline.command_gate("/unused", {"cleanup_timeout": 120, "cleanup_notice": (42, "token")}, False,
                                                       ["true"], render, Mock()), 130)
        relay.assert_called_once_with("/unused", signal.SIGINT)
        wait.assert_not_called()
        # The gate can still be behind the owner's admission state.
        notice.assert_not_called()

    def test_gate_connect_interrupt_stays_130_if_owner_already_gone(self):
        with (patch.object(sys, "argv", ["gate", "/socket", "0", "{}", "cmd"]),
              patch.object(ssh_pipeline.socket, "socket") as socket_factory,
              patch.object(ssh_pipeline, "signal_owner", side_effect=FileNotFoundError),
              patch.object(ssh_pipeline, "pipeline_stderr")):
            socket_factory.return_value.__enter__.return_value.connect.side_effect = KeyboardInterrupt
            self.assertEqual(ssh_pipeline.command_gate_main(None), 130)

    def test_gate_interrupt_after_connect_stays_130_if_setup_owner_is_gone(self):
        for error in (FileNotFoundError, ProcessLookupError):
            with (self.subTest(error=error),
                  patch.object(sys, "argv", ["gate", "/socket", "0", "{}", "cmd"]),
                  patch.object(ssh_pipeline.socket, "socket"),
                  patch.object(ssh_pipeline, "signal_owner", side_effect=error),
                  patch.object(ssh_pipeline, "pipeline_stderr") as diagnostic):
                self.assertEqual(ssh_pipeline.command_gate_main(Mock(side_effect=KeyboardInterrupt)), 130)
                self.assertEqual(diagnostic.call_args.args[0], b"[cancelled]\n")

    def test_completed_exit_status_does_not_mark_abandoned_cleanup(self):
        with (patch.object(sys, "argv", ["gate", "/socket", "0", "{}", "cmd"]),
              patch.object(ssh_pipeline, "command_gate", return_value=254),
              patch.object(ssh_pipeline, "announce_gate_cleanup") as notice):
            self.assertEqual(ssh_pipeline.command_gate_main(None), 254)
        notice.assert_not_called()

    def test_interrupted_gate_acknowledges_owner_without_starting_payload(self):
        owner_peer, command_peer = socket.socketpair()
        with owner_peer, command_peer, ThreadPoolExecutor(1) as pool:
            command_peer.settimeout(6)
            gate = ssh_pipeline.SetupGate.__new__(ssh_pipeline.SetupGate)
            gate.peer, gate.command_admitted = owner_peer, False

            def finish():
                code = gate.receive_status(lambda: signal.SIGINT)
                gate.send("end-diagnostics")
                self.assertEqual(ssh_pipeline.receive(owner_peer, bytearray(), 2), ["drained"])
                gate.send("status", code)

            owner = pool.submit(finish)
            self.assertEqual(ssh_pipeline.receive_cleanup(command_peer, bytearray(), cancelling=True), 130)
            owner.result(timeout=2)
            self.assertFalse(gate.command_admitted)

    def test_diagnostics_wait_survives_a_crossed_cancel_acknowledgement(self):
        owner_peer, command_peer = socket.socketpair()
        with owner_peer, command_peer:
            owner_peer.settimeout(2)
            gate = ssh_pipeline.SetupGate.__new__(ssh_pipeline.SetupGate)
            gate.peer = owner_peer
            command_peer.sendall(packet("exit", 130) + packet("drained"))
            gate.finish_diagnostics(signal.SIGINT)
            self.assertEqual(ssh_pipeline.receive(command_peer, bytearray(), 2), ["end-diagnostics"])

    def test_gate_loss_after_pty_admission_does_not_confirm_cleanup(self):
        gate = Mock()
        child = Mock()
        with (patch.object(ssh_pipeline, "receive",
                           side_effect=[["started", [123, True]], ConnectionError("gate disappeared")]),
              patch.object(ssh_pipeline, "CommandHandle", return_value=child),
              self.assertRaises(ssh_pipeline.CommandStateUnknown)):
            ssh_pipeline.SetupGate.receive_status(gate, lambda: False)
        gate.send.assert_called_once_with("go")
        self.assertTrue(gate.command_admitted)
        child.stop.assert_called_once()
        child.close.assert_called_once()

    def test_command_channel_retries_only_a_confirmed_pre_dispatch_refusal(self):
        refused = b"mux_client_request_session: session request failed: Session open refused by peer\n"
        lost = b"mux_client_request_session: read from master failed: Broken pipe\n"
        exit_255 = b"debug2: Received exit status from master 255\n"
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "ssh.log"
            owner = Mock()
            owner.poll.return_value = None
            for cases, expected, waits in (
                ([(255, refused), (255, refused), (0, None)], (0, b"", False), [1, 2]),
                ([(255, refused)] * 3, (255, refused, True), [1, 2]),
                ([(255, refused), (255, None)], (255, b"", False), [1]),
                ([(255, lost)], (255, lost, False), []),
                ([(255, exit_255)], (255, exit_255, False), []),
            ):
                with self.subTest(cases=cases):
                    reports = iter(cases)

                    def run(argv):
                        self.assertFalse(log.exists())
                        status, diagnostic = next(reports)
                        if diagnostic is not None:
                            log.write_bytes(diagnostic)
                        return status

                    with patch("oncolab.cli.sp.call", side_effect=run) as ssh, patch("oncolab.cli.sleep") as sleep:
                        self.assertEqual(call_command_ssh(["ssh"], log, None, owner), expected)
                        self.assertEqual(ssh.call_count, len(cases))
                        self.assertEqual([args[0] for args, _ in sleep.call_args_list], waits)

    def test_gate_failure_erases_the_handoff_before_diagnostic(self):
        for took_over in (False, True):
            with self.subTest(took_over=took_over):
                terminal = io.StringIO()

                def fail(*args):
                    if took_over:
                        args[-1](erase=False)
                    raise OSError("connection closed")

                def diagnostic(data):
                    terminal.write(data.decode())

                with (patch.object(sys, "argv", ["gate", "/socket", "0", '{"terminal_handoff":"waiting"}', "cmd"]),
                      patch.object(sys, "stdout", terminal),
                      patch.object(ssh_pipeline, "command_gate", side_effect=fail),
                      patch.object(ssh_pipeline, "pipeline_stderr", side_effect=diagnostic)):
                    self.assertEqual(ssh_pipeline.command_gate_main(None), 1)
                prefix = "\x1b[A\r" if took_over else "\x1b[A\r\x1b[K"
                self.assertTrue(terminal.getvalue().startswith(prefix + "[Setup channel closed]"))
                self.assertEqual(terminal.getvalue().count("\x1b[A"), 1)

    def test_native_pty_delivers_ctrl_c_to_command_then_gate(self):
        owner, gate = socket.socketpair()
        pid, fd = pty.fork()
        if pid == 0:
            owner.close()
            gate_fd = gate.fileno()
            os.set_inheritable(gate_fd, True)
            command = """
import os, socket, sys, time
from oncolab.ssh_pipeline import gated_command

with socket.socket(fileno=int(sys.argv[1])) as gate:
    status = gated_command(gate, bytearray(), '/', dict(os.environ), [sys.executable, '-c', sys.argv[2]])
    try:
        print('EXIT', status, flush=True)
        time.sleep(60)
    except KeyboardInterrupt:
        print('cleanup interrupted', flush=True)
"""
            payload = """
import os, termios, time

assert os.tcgetpgrp(0) == os.getpgrp()
try:
    print('command ready', flush=True)
    time.sleep(60)
except KeyboardInterrupt:
    attrs = termios.tcgetattr(0)
    attrs[3] &= ~termios.ISIG
    termios.tcsetattr(0, termios.TCSANOW, attrs)
    raise
"""
            os.execv(sys.executable, [sys.executable, "-c", command, str(gate_fd), payload])
        gate.close()
        output = bytearray()

        def wait_for(marker):
            deadline = time.monotonic() + 6
            while marker not in output and time.monotonic() < deadline:
                if select.select([fd], [], [], .1)[0]:
                    data = os.read(fd, 65536)
                    if not data:
                        break
                    output.extend(data)
            self.assertIn(marker, output)

        try:
            owner.settimeout(6)
            with owner.makefile("rb") as owner_input:
                self.assertEqual(json.loads(owner_input.readline())[0], "started")
            owner.sendall(packet("go"))
            wait_for(b"command ready")
            os.write(fd, b"\x03")
            wait_for(b"EXIT 130")
            os.write(fd, b"\x03")
            wait_for(b"cleanup interrupted")
        finally:
            owner.close()
            os.close(fd)
            try:
                os.kill(pid, 9)
            except ProcessLookupError:
                pass
            os.waitpid(pid, 0)

    def test_setup_precedes_drive_config_and_command_waits(self):
        self.run_pipeline(relay_terminal=True)

    def test_pruned_drive_is_not_advertised_in_parallel_channel(self):
        self.run_pipeline(pruned_mount=True)

    def test_timings_retains_only_the_blocking_jobs_on_stderr(self):
        self.run_pipeline(timings=True)

    def test_command_disconnect_cancels_setup_and_releases_vm(self):
        self.run_pipeline(disconnect=True)

    @unittest.skipUnless(sys.platform == "linux", "setup owner identity uses Linux pidfds")
    def test_sigint_during_setup_cancels_both_channels_with_status_130(self):
        for hold_accept in (False, True):
            with self.subTest(hold_accept=hold_accept):
                self.run_pipeline(cancel_client=True, hold_accept=hold_accept)

    def test_failed_setup_skips_command_and_unassigns(self):
        self.run_pipeline(setup_fails=True)

    def test_setup_interrupt_requests_stop_before_pending_mount_finishes(self):
        for disconnect_during_mount in (False, True):
            with self.subTest(disconnect=disconnect_during_mount):
                self.run_pipeline(cancel_mount=True, disconnect_during_mount=disconnect_during_mount)

    def test_setup_interrupt_requests_stop_with_backpressured_diagnostics(self):
        self.run_pipeline(setup_fails=True, cancel_diagnostics=True)

    def test_signal_to_setup_owner_reaches_running_piped_command(self):
        for signum in (signal.SIGINT, signal.SIGHUP, signal.SIGTERM):
            with self.subTest(signum=signum):
                self.run_pipeline(cancel_owner=signum)

    def test_vm_release_start_failure_is_reported_to_command_client(self):
        self.run_pipeline(release_fails=True)

    def test_user_environment_is_applied_after_admission(self):
        self.run_pipeline(native_env=True)

    def test_payload_exit_125_does_not_report_vm_release_failure(self):
        self.run_pipeline(payload_status=125)

    def test_teardown_output_survives_backpressure_before_vm_release(self):
        self.run_pipeline(slow_stderr=True, payload_status=0)

    def test_workdir_error_does_not_publish_the_setup_gate(self):
        self.run_pipeline(preflight_fails=True)

    def test_release_ownership_transfers_before_setup_is_staged(self):
        for armed in (False, True):
            with self.subTest(armed=armed):
                self.run_pipeline(reject_staging=True, arm_owner=armed)

    def run_pipeline(self, *, disconnect=False, setup_fails=False, cancel_owner=False, cancel_client=False,
                     release_fails=False, native_env=False, slow_stderr=False, payload_status=255,
                     preflight_fails=False, timings=False, pruned_mount=False, hold_accept=False, relay_terminal=False,
                     cancel_mount=False, cancel_diagnostics=False, disconnect_during_mount=False, reject_staging=False,
                     arm_owner=True):
        with tempfile.TemporaryDirectory(prefix="ocp-", dir="/tmp") as directory:
            root = Path(directory)
            if release_fails:
                (root / "fail-release").touch()
            if cancel_mount:
                (root / "block-mount").touch()
            if cancel_diagnostics:
                (root / "block-diagnostics").touch()
            if hold_accept:
                (root / "hold-accept").touch()
            with socket.socket(socket.AF_UNIX) as probe:
                try:
                    probe.bind(str(root / "probe"))
                except OSError as exc:
                    if exc.errno in (errno.EPERM, errno.EACCES):
                        self.skipTest("sandbox prevents Unix socket binding")
                    raise
            drive = str(root / "drive")
            control = str(root / "gate" / "control.sock")
            mark = 'from pathlib import Path; Path("independent").touch()'
            if setup_fails:
                mark += '; raise SystemExit(7)'
            config = {
                "pipeline_role": "setup", "pipeline_control": control, "debug": True,
                "pipeline_dirs": {drive: {}}, "entrypoint": [], "workdir": directory,
                "pipeline_relay_terminal": relay_terminal, "pipeline_release_nonce": "fixture",
                "mounts": {"mounts.work": {"target": "/mock/drive"}},
                "setup": {"independent": {"description": "Independent setup", "needs": [],
                                           "argv": [sys.executable, "-c", mark]}},
            }
            if pruned_mount:
                config["setup_roots"] = ["cached"]
                config["setup"] = {
                    "work": {"description": "work", "needs": [], "mount": "mounts.work"},
                    "cached": {"description": "cached", "needs": ["work"], "skip_if": ["true"]},
                }
            if slow_stderr:
                config["setup"]["independent"]["teardown"] = [
                    sys.executable, "-c",
                    'import sys; from pathlib import Path; Path("teardown").touch(); '
                    'sys.stderr.buffer.write(b"x" * (1024 * 1024))',
                ]
            if preflight_fails:
                (root / "file").touch()
                config["workdir"] = str(root / "file" / "child")
            owner = subprocess.Popen(
                [sys.executable, "-c", DRIVE_FIXTURE, drive, "0", json.dumps(config), "unused"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            client = None
            try:
                if preflight_fails:
                    out, err = owner.communicate(timeout=5)
                    self.assertNotIn(SETUP_LISTENING, out)
                    self.assertIn(b"[Remote preparation failed]", err)
                    self.assertFalse((root / "unassigned").exists())
                    return
                self.assertTrue(select.select([owner.stdout], [], [], 10)[0])
                self.assertEqual(owner.stdout.readline(), SETUP_LISTENING)
                if arm_owner:
                    owner.stdin.write(ARM_SETUP)
                    owner.stdin.flush()
                    self.assertTrue(select.select([owner.stdout], [], [], 5)[0])
                    self.assertEqual(owner.stdout.readline(), SETUP_ARMED)
                if reject_staging:
                    owner.communicate(b"", timeout=5)
                    self.assertEqual((root / "unassigned").exists(), arm_owner)
                    self.assertFalse((root / "independent").exists())
                    return
                spawn = (
                    'import os, pathlib, sys; '
                    'assert pathlib.Path("mount-started").exists(); '
                    'assert not pathlib.Path("owner-cleaned").exists(); '
                    'assert os.environ["SETUP_VALUE"] == "early"; '
                    'assert os.environ["COMMAND_VALUE"] == "late"; '
                    'assert os.environ["COLAB_DRIVE"] == "/mock/drive"; '
                    'assert os.environ["COMMAND_DRIVE"] == "/mock/drive"; '
                    'assert os.environ["PATH"].startswith("/content/tools:/opt/command-tools:"); '
                    f'print(sys.stdin.read(), end=""); raise SystemExit({payload_status})'
                )
                if pruned_mount:
                    spawn = (
                        'import os; '
                        'assert "COLAB_DRIVE" not in os.environ; '
                        'assert "ONCOLAB_MOUNT_WORK" not in os.environ'
                    )
                gate = embedded_gate(inspect.getsource(ssh_pipeline),
                                     tuple(inspect.getsource(fn) for fn in (format_duration, display_label, SetupTimeline, completed_steps, setup_summary_socket, progress)))
                if cancel_client:
                    gate = gate.replace("raise SystemExit(command_gate_main(progress))", """
def tracked_progress(*args, **kwargs):
    Path(sys.argv[1]).parents[1].joinpath("gate-observing").touch()
    return progress(*args, **kwargs)
raise SystemExit(command_gate_main(tracked_progress))
""")
                command = ["/bin/sh", "-c", 'test "$PYTHONHOME" = /nonexistent && cat; exit 255'] if native_env else [
                    sys.executable, "-c", spawn]
                if cancel_owner:
                    command = [sys.executable, "-c", """
import signal, subprocess, time
from pathlib import Path

def interrupted(signum, _):
    Path("command-signal").write_text(str(signum))
    raise SystemExit(0)

for signum in (signal.SIGINT, signal.SIGHUP, signal.SIGTERM):
    signal.signal(signum, interrupted)
subprocess.Popen(["/bin/sh", "-c", "sleep .8; touch command-escaped"])
Path("command-active").touch()
time.sleep(10)
"""]
                client = subprocess.Popen(
                    [sys.executable, "-c", gate, control, "0", json.dumps({"timings": timings}), *command],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    env=os.environ | {"PATH": "/opt/command-tools:" + os.environ["PATH"]},
                )
                command_env = {"COMMAND_VALUE": "late"}
                if native_env:
                    command_env["PYTHONHOME"] = "/nonexistent"
                if pruned_mount:
                    owner.stdin.write(packet({}, {}, {}))
                    owner.stdin.flush()
                    out, err = client.communicate(timeout=8)
                    self.assertEqual((client.returncode, out, err), (0, b"", b""))
                    owner.wait(timeout=8)
                    self.assertEqual(owner.returncode, 0)
                    self.assertTrue((root / "unassigned").exists())
                    self.assertFalse((root / "prerequisites").exists())
                    return
                owner.stdin.write(packet({"SETUP_VALUE": "early"}, command_env,
                                         {"COMMAND_DRIVE": "${COLAB_DRIVE}", "PATH": "/content/tools:${PATH}"}))
                owner.stdin.flush()
                if relay_terminal:
                    self.assertTrue(select.select([owner.stdout], [], [], 3)[0])
                    self.assertEqual(owner.stdout.read(1), COMMAND_GATE_READY)
                wait_file(root / "independent")
                wait_file(root / "prerequisites")
                self.assertFalse((root / "mount-started").exists())
                self.assertIsNone(client.poll())
                early_error = b""
                if cancel_diagnostics:
                    wait_file(root / "sending-diagnostics")
                    self.assertTrue(select.select([client.stderr], [], [], 3)[0])
                    # Keep stderr backpressured while asserting that the stop
                    # worker is independent of the blocked setup owner.
                    owner.send_signal(signal.SIGINT)
                    release = root / "unassigned"
                    wait_file(release)
                    deadline = time.monotonic() + 1
                    while not release.stat().st_size and time.monotonic() < deadline:
                        time.sleep(.02)
                    self.assertEqual(release.read_bytes(), b"stop\n")
                    return
                if setup_fails:
                    # In a pipe, don't hold an already failed task's error
                    # until independent work (here the Drive config) finishes.
                    self.assertTrue(select.select([client.stderr], [], [], 5)[0])
                    early_error = client.stderr.readline()
                    self.assertIn(b"[Setup failed] Independent setup (exit 7).", early_error)
                if cancel_client:
                    wait_file(root / "gate-observing")
                    client.send_signal(signal.SIGINT)
                    self.assertEqual(client.communicate(timeout=10), (b"", b"[cancelled]\n"))
                    owner.wait(timeout=10)
                    self.assertEqual((client.returncode, owner.returncode), (130, 130))
                    self.assertFalse((root / "owner-cleaned").exists())
                    self.assertTrue((root / "unassigned").exists())
                    self.assertFalse((root / "mount-started").exists())
                    return
                if disconnect:
                    wait_file(root / "control-attached")
                    client.kill()
                    client.communicate(timeout=5)
                    owner.wait(timeout=8)
                    self.assertTrue((root / "owner-cleaned").exists())
                    self.assertTrue((root / "unassigned").exists())
                    self.assertFalse((root / "mount-started").exists())
                    return
                if timings:
                    # Make config, not process teardown, the final blocker.
                    wait_file(root / "independent-finished")
                owner.stdin.write(b'"cHJpdmF0ZSBjb25maWd1cmF0aW9u"\n')
                owner.stdin.flush()
                if cancel_mount:
                    wait_file(root / "mount-pending")
                    # This case asserts the connected gate's status. Wait
                    # for it independently of the owner's mount readiness.
                    wait_file(root / "control-attached")
                    if disconnect_during_mount:
                        # Model a refused signal exec, followed by payload
                        # closure and another native signal on the freed slot.
                        client.kill()
                        wait_file(root / "mount-cancelling")
                        self.assertFalse((root / "unassigned").exists())
                    owner.send_signal(signal.SIGINT)
                    try:
                        deadline = time.monotonic() + 2
                        while not (root / "unassigned").exists() and time.monotonic() < deadline:
                            time.sleep(.02)
                        self.assertTrue((root / "unassigned").exists(), "VM stop waited for mount cancellation")
                    finally:
                        (root / "allow-mount-finish").touch()
                    out, err = client.communicate(timeout=8)
                    owner.wait(timeout=8)
                    self.assertIn(cancelled_setup_frame("fixture"), owner.stdout.read().splitlines())
                    self.assertEqual((root / "unassigned").read_bytes(), b"stop\n")
                    if not disconnect_during_mount:
                        self.assertEqual((out, err), (b"", b""))
                        self.assertEqual((owner.returncode, client.returncode), (130, 130))
                        self.assertFalse((root / "owner-cleaned").exists())
                    return
                if cancel_owner:
                    wait_file(root / "command-active")
                    owner.send_signal(cancel_owner)
                    _, err = client.communicate(timeout=8)
                    self.assertEqual((client.returncode, err), (128 + cancel_owner, b""))
                    owner.wait(timeout=8)
                    self.assertEqual(owner.returncode, 128 + cancel_owner)
                    self.assertEqual((root / "command-signal").read_text(), str(cancel_owner))
                    self.assertTrue((root / "unassigned").exists())
                    time.sleep(.9)
                    self.assertFalse((root / "command-escaped").exists())
                    return
                if slow_stderr:
                    client.stdin.write(b"untouched stdin\n")
                    client.stdin.close()
                    client.stdin = None
                    wait_file(root / "teardown")
                    time.sleep(3.2)
                    self.assertFalse((root / "unassigned").exists())
                    out, err = client.communicate(timeout=15)
                    self.assertEqual(err, b"x" * (1024 * 1024))
                    err = b""
                else:
                    out, err = client.communicate(b"untouched stdin\n", timeout=15)
                if release_fails:
                    self.assertEqual((client.returncode, out), (125, b"untouched stdin\n"))
                    self.assertIn(b"[VM release unconfirmed]", err)
                elif setup_fails:
                    self.assertEqual((client.returncode, out), (7, b""))
                    self.assertEqual(early_error + err, b"[Setup failed] Independent setup (exit 7).\n")
                else:
                    self.assertEqual((client.returncode, out), (payload_status, b"untouched stdin\n"))
                    if timings:
                        for label in ("Setting up…", "Receiving Drive config…", "Starting Drive mounts…",
                                      "Mounting work…"):
                            self.assertIn(("✓ " + label).encode(), err)
                        self.assertNotIn(b"Independent setup", err)
                    else:
                        self.assertEqual(err, b"")
                _, err = owner.communicate(timeout=10)
                expected = 125 if release_fails else (7 if setup_fails else payload_status)
                self.assertEqual((owner.returncode, err), (expected, b""))
                self.assertTrue((root / "owner-cleaned").exists())
                self.assertEqual((root / "unassigned").exists(), not release_fails)
            finally:
                for process in (client, owner):
                    if process is not None:
                        if process.poll() is None:
                            process.kill()
                        process.communicate()
