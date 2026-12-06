"""Run from the remote SSH shell's EXIT trap, with all streams detached."""

import os
import select
import sys
from time import sleep

def main():
    from google.colab.runtime import unassign

    key = b"TBE_RUNTIME_ADDR"
    if key not in os.environb:
        with open("/proc/1/environ", "rb") as environ:
            os.environb[key] = next(item[len(key) + 1:] for item in environ.read().split(b"\0")
                                    if item.startswith(key + b"="))

    if os.fork() == 0:
        os.setsid()
        # Give sshd time to deliver the exit status and any buffered output.
        # Closing the control master normally wakes the helper immediately.
        try:
            fd = os.pidfd_open(int(sys.argv[1]))
            poll = select.poll()
            poll.register(fd, select.POLLIN)
            poll.poll(10_000)
        except (AttributeError, OSError, ValueError):
            sleep(1)
        unassign()


if __name__ == "__main__":
    main()
