"""Keep the private controlling terminal while OpenSSH authenticates and attaches."""
import asyncio
import os
import signal
import sys


async def attach(master, client):
    transport = await asyncio.create_subprocess_exec(*master)
    status = await transport.wait()
    if status < 0:
        number = -status
        if number != signal.SIGKILL:
            signal.signal(number, signal.SIG_DFL)
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {number})
        signal.raise_signal(number)
    if status:
        return status
    os.execvp(client[0], client)


if __name__ == "__main__":
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    failure_path = sys.argv[1]
    boundary = 3 + int(sys.argv[2])
    try:
        status = asyncio.run(attach(sys.argv[3:boundary], sys.argv[boundary:]))
    except OSError as exc:
        with open(failure_path, "w", encoding="ascii") as error:
            error.write(str(exc.errno))
        status = 1
    sys.exit(status)
