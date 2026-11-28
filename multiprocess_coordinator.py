import logging
import multiprocessing
import signal
import time
from collections.abc import Callable

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = logging.getLogger(__name__)


class MultiprocessConfig(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='MULTIPROCESS_')

    PROCESSES: int = Field(default=1, ge=1, le=32)
    SHUTDOWN_TIMEOUT_SECONDS: float = Field(default=20, gt=0, allow_inf_nan=False)


def _run_worker(worker_fn: Callable[[Callable[[], bool]], None]) -> None:
    shutdown_requested = False

    def request_shutdown(_signum, _frame):
        nonlocal shutdown_requested
        shutdown_requested = True

    def should_stop() -> bool:
        return shutdown_requested

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    worker_fn(should_stop)


class MultiprocessCoordinator:
    def __init__(
        self,
        worker_fn: Callable[[Callable[[], bool]], None],
        config: MultiprocessConfig | None = None,
    ):
        self.worker_fn = worker_fn
        self.config = config if config is not None else MultiprocessConfig()

    def run(self) -> None:
        """Call from the main thread under an if __name__ == '__main__' guard."""
        ctx = multiprocessing.get_context('spawn')
        processes = []
        previous_handlers = {}
        shutdown_requested = False

        def request_shutdown(_signum, _frame):
            nonlocal shutdown_requested
            shutdown_requested = True

        def start_worker(name):
            process = ctx.Process(
                target=_run_worker,
                args=(self.worker_fn,),
                name=name,
                daemon=False,
            )
            process.start()
            logger.info('Started %s (PID %s)', process.name, process.pid)
            return process

        try:
            for signum in (signal.SIGTERM, signal.SIGINT):
                previous_handlers[signum] = signal.signal(signum, request_shutdown)

            for index in range(self.config.PROCESSES):
                if shutdown_requested:
                    break
                processes.append(start_worker(f'migration-worker-{index}'))

            while not shutdown_requested:
                time.sleep(1)
                for index, process in enumerate(processes):
                    if shutdown_requested:
                        break
                    if process.is_alive():
                        continue
                    process.join()
                    logger.warning('%s exited with code %s, restarting', process.name, process.exitcode)
                    processes[index] = start_worker(process.name)
                    process.close()
        finally:
            try:
                logger.info('Stopping workers')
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
