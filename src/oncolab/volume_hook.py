"""Mount or unmount the local NFS export identified by its forwarded port."""

import os
import re
import sys
from pathlib import Path


def run(action, target, port, mode):
    path = Path(target)
    # Linux escapes whitespace and backslashes in mount-table paths.
    field = re.sub(rb"[ \t\n\\]", lambda m: b"\\%03o" % m[0][0], os.fsencode(target))
    rows = Path("/proc/self/mounts").read_bytes().split(b"\n")
    mounts = (row.split(b" ") for row in rows if row)
    matches = [(source, kind, opts.split(b",")) for source, name, kind, opts, *_ in mounts if name == field]
    if action == "unmount":
        if not matches:
            return
        if len(matches) == 1 and path.resolve() == path:
            source, kind, options = matches[0]
            endpoint = {b"addr=127.0.0.1", b"proto=tcp", os.fsencode(f"port={port}")}
            if source == b"127.0.0.1:/" and kind == b"nfs" and endpoint.issubset(options):
                return os.execl("/usr/bin/umount", "umount", "--", target)
        raise ValueError("Volume target is no longer the expected mount.")
    if path.resolve() != path or matches:
        raise ValueError("Volume target is a symlink or is already mounted.")
    path.mkdir(parents=True, exist_ok=True)
    options = (f"vers=3,tcp,mountproto=tcp,nolock,noresvport,nosuid,nodev,{mode},"
               f"addr=127.0.0.1,mountaddr=127.0.0.1,port={port},mountport={port}")
    os.execl("/usr/bin/mount", "mount", "-i", "-t", "nfs", "-o", options, "127.0.0.1:/", target)


if __name__ == "__main__":
    try:
        run(*sys.argv[1:])
    except (OSError, ValueError) as exc:
        print(f"Volume {sys.argv[1]} failed: {exc}", file=sys.stderr)
        sys.exit(1)
