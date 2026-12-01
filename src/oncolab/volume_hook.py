"""Perform mount and unmount of one expected local-directory volume on the VM.

Validate the mount, sync and unmount it normally, and request host
writeback. The cache and writeback confirmation belong to volumes.py.
"""

import asyncio
import re
import sys
from pathlib import Path
from urllib.request import ProxyHandler, Request, build_opener


def mounted(target):
    for row in Path("/proc/self/mounts").read_text().splitlines():
        source, path, kind, options, *_ = row.split()
        path = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), path)
        if path == target:
            return source, kind, options.split(",")
    return None


def notify_host(flush_port, token, *, arm=False):
    opener = build_opener(ProxyHandler({}))
    path = f"arm/{token}" if arm else token
    request = Request(f"http://127.0.0.1:{flush_port}/{path}", method="POST")
    with opener.open(request, timeout=5 if arm else 125) as response:
        if response.status != 204:
            raise ValueError("Host did not acknowledge the mount." if arm else "Host did not confirm volume writeback.")


def mount_command(argv, *, timeout):
    async def execute():
        process = await asyncio.create_subprocess_exec(*argv, stdin=asyncio.subprocess.DEVNULL)
        try:
            status = await asyncio.wait_for(process.wait(), timeout)
        except TimeoutError:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()
            raise RuntimeError(f"{argv[0]} timed out after {timeout} seconds") from None
        if status:
            raise RuntimeError(f"{argv[0]} failed (exit {status})")

    asyncio.run(execute())


def run(action, target, port, mode, flush_port, token, arm=""):
    match = mounted(target)
    ours = match and match[:2] == ("127.0.0.1:/", "nfs") and f"port={port}" in match[2]
    if action == "mount":
        path = Path(target)
        if path.resolve() != path or match:
            raise ValueError("Volume target is a symlink or is already mounted.")
        path.mkdir(parents=True, exist_ok=True)
        options = (f"vers=3,tcp,mountproto=tcp,nolock,noresvport,nosuid,nodev,{mode},"
                   f"addr=127.0.0.1,mountaddr=127.0.0.1,port={port},mountport={port}")
        if arm == "arm":
            notify_host(flush_port, token, arm=True)
        mount_command(["/usr/bin/mount", "-i", "-t", "nfs", "-o", options, "127.0.0.1:/", target],
                       timeout=20)
    else:
        if match and not ours:
            raise ValueError("Volume target is no longer the expected mount; refusing to unmount it.")
        if ours:
            if mode == "rw":
                mount_command(["/usr/bin/sync", "-f", target], timeout=30)
            mount_command(["/usr/bin/umount", target], timeout=30)
        if mode == "rw":
            # The kernel's acknowledgement does not drain rclone's host-side VFS.
            notify_host(flush_port, token)


if __name__ == "__main__":
    try:
        run(*sys.argv[1:])
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"Volume {sys.argv[1]} failed: {exc}", file=sys.stderr)
        sys.exit(1)
