"""Mount one local directory through its forwarded NFS port on the VM."""

import os
import sys
from pathlib import Path


def run(action, target, port, mode):
    path = Path(target)
    if path.resolve() != path or path.is_mount():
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
