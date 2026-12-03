"""SIGTERM handling for the data-fetcher: exit cleanly, or finish a step first."""

import contextlib
import signal
import threading

from utils.logging_config import Logger


def _exit_on_sigterm(signum, frame):
    raise SystemExit(128 + signum)


def exit_cleanly_on_sigterm():
    """Turn SIGTERM into SystemExit.

    `docker stop` (and so every redeploy) sends SIGTERM, which by default ends
    the process without unwinding the stack. Raising SystemExit instead lets
    context managers run, so CacheManager writes the push progress (#108).
    """
    signal.signal(signal.SIGTERM, _exit_on_sigterm)


@contextlib.contextmanager
def defer_sigterm(reason):
    """Hold a SIGTERM until the block ends, then exit as usual (#211).

    For steps that must never stop halfway, such as a Kaggle upload and the
    cleanup after it. A SIGTERM inside the block is logged and remembered; when
    the block ends, normally or with an error, the process exits with the same
    code `exit_cleanly_on_sigterm` uses. Without a SIGTERM the block behaves as
    if this wrapper were not there.

    Signal handlers can only be set from the main thread; elsewhere this does
    nothing.
    """
    # Step 1: only the main thread can change signal handlers.
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    # Step 2: remember a SIGTERM instead of exiting.
    received = []

    def _remember(signum, _frame):
        if not received:
            Logger.warning(
                "SIGTERM received during %s; exiting once it finishes", reason
            )
        received.append(signum)

    previous = signal.signal(signal.SIGTERM, _remember)
    try:
        yield
    finally:
        # Step 3: put the old handler back, then exit if a SIGTERM came in.
        signal.signal(signal.SIGTERM, previous)
        if received:
            raise SystemExit(128 + received[0])
