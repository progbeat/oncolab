import shlex
import sys


def fake_runtime(root):
    runtime = root / "google" / "colab" / "runtime.py"
    runtime.parent.mkdir(parents=True)
    runtime.write_text("def unassign(): pass\n")
    return {"PYTHONPATH": str(root), "TBE_RUNTIME_ADDR": "fixture"}


def fake_colab(root):
    """Use a fake Python launcher so the installed CLI is exercised offline."""
    tools = root / "colab tool"
    tools.joinpath("bin").mkdir(parents=True)
    tools.joinpath("pyvenv.cfg").touch()
    launcher = tools / "bin/python"
    launcher.write_text(
        f"#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(root / 'allocator.py'))} \"$@\"\n"
    )
    launcher.chmod(0o755)
    (root / "allocator.py").write_text("""
import json, os, signal, sys, time
from pathlib import Path
if Path(sys.argv[1]).name == "colab":
    del sys.argv[1]
    if "--proxy-mode" in sys.argv:
        heading = "Forbidden (HTTP 403)" if os.environ["TEST_SSH_RETRY"] == "proxy-auth" else "new wording"
        print(f"[colab] {heading}: https://private/fixture-secret", file=sys.stderr)
        sys.exit(1)
assert sys.argv[1] == "-I" and sys.argv[2].endswith("/allocation_worker.py")
if sys.argv[3:4] == ["--stop"]:
    assert sys.argv[4] == "fixture-vm"
    if ready := os.environ.get("TEST_RELEASE_READY"):
        Path(ready).touch()
        if gate := os.environ.get("TEST_RELEASE_GATE"):
            while not Path(gate).exists():
                time.sleep(.02)
        else:
            time.sleep(.4)
    if marker := os.environ.get("TEST_RELEASE_MARKER"):
        Path(marker).touch()
    sys.exit(int(os.environ.get("TEST_RELEASE_STATUS", "0")))
mode = os.environ.get("TEST_ALLOCATION", "success")
if mode == "crash":
    print("Traceback (most recent call last):", file=sys.stderr)
    print("│ /fake/auth.py:12 in open_session │", file=sys.stderr)
    print("RuntimeError: secret-token", file=sys.stderr, flush=True)
    sys.exit(2)
if mode == "login":
    print("[VM creation failed] No usable Colab credentials. Run 'colab sessions' in a terminal to sign in.", file=sys.stderr)
    sys.exit(10)
if mode == "unconfirmed":
    print("[VM creation unconfirmed] HTTP 503 Service Unavailable. Could not confirm allocation; check 'colab sessions'.", file=sys.stderr)
    sys.exit(10)
if mode == "holdoff":
    print("[VM creation failed] HTTP 429 Too Many Requests; retry after 1.1d", file=sys.stderr)
    sys.exit(10)
if mode == "cancel":
    print(json.dumps({"label": "Waiting to retry…", "detail": "TEST_BACKOFF_STARTED", "deadline": time.monotonic() + 40}), flush=True)
    if ready := os.environ.get("TEST_ALLOCATION_READY"):
        Path(ready).touch()
    try:
        time.sleep(40)
    except KeyboardInterrupt:
        sys.exit(130)
store, name = sys.argv[3:5]
def save_session():
    Path(store).write_text(json.dumps({name: {"endpoint": "fixture-vm"}}))

if gate := os.environ.get("TEST_ALLOCATION_GATE"):
    if ready := os.environ.get("TEST_ALLOCATION_READY"):
        def complete_on_cancel(*_):
            save_session()
            sys.exit(130)
        signal.signal(signal.SIGINT, complete_on_cancel)
        Path(ready).touch()
    while not Path(gate).exists():
        time.sleep(.02)
save_session()
""")
    colab = tools / "bin/colab"
    (root / "colab").symlink_to(colab)
    colab.write_text("#!/bin/sh\n" + "'''exec' " + shlex.quote(str(launcher)) + ' "$0" "$@"\n' + "' '''\n")
    colab.chmod(0o755)
