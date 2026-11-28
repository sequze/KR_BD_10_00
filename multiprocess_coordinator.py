import logging
import multiprocessing
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass
from multiprocessing.process import BaseProcess

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = logging.getLogger(__name__)

POLL_INTERVAL = 1.0
INITIAL_RESTART_DELAY = 1.0
MAX_RESTART_DELAY = 30.0
STABLE_RUN_SECONDS = 60.0


class MultiprocessConfig(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='MULTIPROCESS_')

    PROCESSES: int = Field(default=1, ge=1, le=32)
    SHUTDOWN_TIMEOUT_SECONDS: float = Field(default=20, gt=0, allow_inf_nan=False)


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s %(levelname)s [%(processName)s:%(process)d] %(name)s: %(message)s',
    )


def _run_worker(
    worker_fn: Callable[[Callable[[], bool]], None],
    configure_logging: Callable[[], None],
) -> None:
    shutdown_requested = False

    def request_shutdown(_signum, _frame):
        nonlocal shutdown_requested
        shutdown_requested = True

    def should_stop() -> bool:
        return shutdown_requested

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    configure_logging()
    if not should_stop():
        worker_fn(should_stop)


@dataclass
class _WorkerSlot:
    process: BaseProcess | None = None
    started_at: float = 0.0
    restart_at: float = 0.0
    restart_delay: float = INITIAL_RESTART_DELAY


class MultiprocessCoordinator:
    """Supervise long-running workers. Any exit before shutdown is restarted."""

    def __init__(
        self,
        worker_fn: Callable[[Callable[[], bool]], None],
        config: MultiprocessConfig | None = None,
        *,
        configure_logging: Callable[[], None] = _configure_logging,
    ):
        self.worker_fn = worker_fn
        self.config = config if config is not None else MultiprocessConfig()
        self.configure_logging = configure_logging

    def run(self) -> None:
        """Call from the main thread under an if __name__ == '__main__' guard.

        worker_fn and configure_logging must be importable by spawned children.
        configure_logging runs in each child; configure the parent's logging at entrypoint.
        """
        ctx = multiprocessing.get_context('spawn')
        slots = [_WorkerSlot() for _ in range(self.config.PROCESSES)]
        previous_handlers = {}
        shutdown_requested = False

        def request_shutdown(_signum, _frame):
            nonlocal shutdown_requested
            shutdown_requested = True

        try:
            for signum in (signal.SIGTERM, signal.SIGINT):
                previous_handlers[signum] = signal.signal(signum, request_shutdown)

            while not shutdown_requested:
                for index, slot in enumerate(slots):
                    if shutdown_requested:
                        break
                    process = slot.process
                    if process is not None:
                        if process.is_alive():
                            continue
                        process.join()
                        now = time.monotonic()
                        if now - slot.started_at >= STABLE_RUN_SECONDS:
                            slot.restart_delay = INITIAL_RESTART_DELAY
                        if process.exitcode == 0:
                            logger.warning('%s returned normally before shutdown was requested', process.name)
                        else:
                            logger.error('%s exited with code %s', process.name, process.exitcode)
                        logger.warning('Restarting %s in %.1f seconds', process.name, slot.restart_delay)
                        process.close()
                        slot.process = None
                        slot.restart_at = now + slot.restart_delay
                        slot.restart_delay = min(slot.restart_delay * 2, MAX_RESTART_DELAY)

                    if shutdown_requested or time.monotonic() < slot.restart_at:
                        continue
                    process = ctx.Process(
                        target=_run_worker,
                        args=(self.worker_fn, self.configure_logging),
                        name=f'migration-worker-{index}',
                        daemon=False,
                    )
                    process.start()
                    slot.process = process
                    slot.started_at = time.monotonic()
                    logger.info('Started %s (PID %s)', process.name, process.pid)
                if not shutdown_requested:
                    time.sleep(POLL_INTERVAL)
        finally:
            try:
                logger.info('Stopping workers')
                processes = [slot.process for slot in slots if slot.process is not None]
                for process in processes:
                    if process.is_alive():
                        process.terminate()  # SIGTERM sets the worker's local flag.
                deadline = time.monotonic() + self.config.SHUTDOWN_TIMEOUT_SECONDS
                for process in processes:
                    process.join(timeout=max(0, deadline - time.monotonic()))
                for process in processes:
                    if process.is_alive():
                        logger.warning('Force killing %s', process.name)
                        process.kill()
                for process in processes:
                    process.join()
                    process.close()
            finally:
                for signum, handler in previous_handlers.items():
                    signal.signal(signum, handler)
