"""Unified disjoint-spindle ThreadPoolExecutor scheduler with preemption & cancellation."""

from __future__ import annotations

import concurrent.futures
import os
import signal
import threading
from collections.abc import Callable, Sequence
from types import FrameType

from pelago.copier import TransferCancelledError, execute_transfer_job
from pelago.models import TransferJob, TransferResult
from pelago.sys_ops import PrivilegeManager, RealLinuxBackend, SystemBackend

WorkerFn = Callable[[TransferJob, threading.Event], TransferResult]
PreemptFn = Callable[[], bool]
OnCompleteFn = Callable[[TransferResult], Sequence[TransferJob] | None]
JobProgressFn = Callable[[TransferJob, int, int], None]


class SpindleScheduler:
    """Rolling-refill parallel transfer scheduler enforcing disjoint source/dest spindles."""

    def __init__(
        self,
        max_workers: int | None = None,
        *,
        priv_mgr: PrivilegeManager | None = None,
        backend: SystemBackend | None = None,
        cancel_event: threading.Event | None = None,
        install_signal_handlers: bool = True,
    ) -> None:
        default_workers = min(8, max(2, os.cpu_count() or 4))
        resolved_workers = default_workers if max_workers is None else max_workers
        self.max_workers: int = max(1, min(32, resolved_workers))
        self.priv_mgr: PrivilegeManager | None = priv_mgr
        self.backend: SystemBackend = backend if backend is not None else RealLinuxBackend()
        self.cancel_event: threading.Event = (
            cancel_event if cancel_event is not None else threading.Event()
        )
        self.install_signal_handlers: bool = install_signal_handlers
        self.busy_disks: set[str] = set()
        self.inflight_units: set[tuple[str, str]] = set()

    def cancel(self) -> None:
        """Signal all in-flight and pending jobs to abort cleanly."""
        self.cancel_event.set()

    def reset_cancel(self) -> None:
        """Clear cancellation state before starting a new independent schedule."""
        self.cancel_event.clear()

    @staticmethod
    def _unit_key(job: TransferJob) -> tuple[str, str]:
        return (job.vault, job.rel_path if job.rel_path else job.src_path)

    def _is_runnable(self, job: TransferJob) -> bool:
        if job.src_disk and job.src_disk in self.busy_disks:
            return False
        if job.dst_disk and job.dst_disk in self.busy_disks:
            return False
        return self._unit_key(job) not in self.inflight_units

    def _mark_inflight(self, job: TransferJob) -> None:
        if job.src_disk:
            self.busy_disks.add(job.src_disk)
        if job.dst_disk:
            self.busy_disks.add(job.dst_disk)
        self.inflight_units.add(self._unit_key(job))

    def _release_inflight(self, job: TransferJob) -> None:
        if job.src_disk:
            self.busy_disks.discard(job.src_disk)
        if job.dst_disk:
            self.busy_disks.discard(job.dst_disk)
        self.inflight_units.discard(self._unit_key(job))

    def _default_worker(
        self,
        job: TransferJob,
        cancel_ev: threading.Event,
        progress_cb: JobProgressFn | None,
    ) -> TransferResult:
        cb: Callable[[int, int], None] | None = None
        if progress_cb is not None:

            def _bound_cb(done: int, total: int) -> None:
                progress_cb(job, done, total)

            cb = _bound_cb
        return execute_transfer_job(
            job,
            backend=self.backend,
            cancel_event=cancel_ev,
            progress_cb=cb,
        )

    def run(
        self,
        jobs: Sequence[TransferJob],
        *,
        worker_fn: WorkerFn | None = None,
        progress_cb: JobProgressFn | None = None,
        on_complete: OnCompleteFn | None = None,
        preempt_cb: PreemptFn | None = None,
        poll_interval: float = 0.05,
        install_signal_handlers: bool | None = None,
    ) -> list[TransferResult]:
        """Execute jobs with FIRST_COMPLETED rolling refill across disjoint spindles."""
        if not jobs:
            return []

        pending: list[TransferJob] = list(jobs)
        results: list[TransferResult] = []
        active_futures: dict[concurrent.futures.Future[TransferResult], TransferJob] = {}
        self.busy_disks.clear()
        self.inflight_units.clear()

        use_signals = (
            self.install_signal_handlers
            if install_signal_handlers is None
            else install_signal_handlers
        )
        old_sigint: Callable[[int, FrameType | None], object] | int | None = None
        old_sigterm: Callable[[int, FrameType | None], object] | int | None = None
        signals_installed = False

        if use_signals and threading.current_thread() is threading.main_thread():

            def _handle_signal(_signum: int, _frame: FrameType | None) -> None:
                self.cancel_event.set()

            old_sigint = signal.getsignal(signal.SIGINT)
            old_sigterm = signal.getsignal(signal.SIGTERM)
            signal.signal(signal.SIGINT, _handle_signal)
            signal.signal(signal.SIGTERM, _handle_signal)
            signals_installed = True

        def _wrapped_worker(job: TransferJob) -> TransferResult:
            try:
                if self.cancel_event.is_set():
                    return TransferResult(
                        job=job,
                        success=False,
                        cancelled=True,
                        error="cancelled",
                    )
                if worker_fn is not None:
                    return worker_fn(job, self.cancel_event)
                return self._default_worker(job, self.cancel_event, progress_cb)
            except TransferCancelledError:
                return TransferResult(
                    job=job,
                    success=False,
                    cancelled=True,
                    error="cancelled",
                )
            except Exception as exc:  # noqa: BLE001
                return TransferResult(
                    job=job,
                    success=False,
                    error=str(exc),
                )
            finally:
                if self.priv_mgr is not None:
                    self.priv_mgr.worker_thread_exit()

        try:
            with concurrent.futures.ThreadPoolExecutor(
                max_workers=self.max_workers,
                thread_name_prefix="pelago-spindle",
            ) as executor:
                while pending or active_futures:
                    if not self.cancel_event.is_set():
                        idx = 0
                        while idx < len(pending) and len(active_futures) < self.max_workers:
                            cand = pending[idx]
                            if not self._is_runnable(cand):
                                idx += 1
                                continue
                            pending.pop(idx)
                            self._mark_inflight(cand)
                            if self.priv_mgr is not None:
                                self.priv_mgr.worker_thread_enter()
                            try:
                                fut = executor.submit(_wrapped_worker, cand)
                            except BaseException:
                                self._release_inflight(cand)
                                if self.priv_mgr is not None:
                                    self.priv_mgr.worker_thread_exit()
                                raise
                            active_futures[fut] = cand

                    if not active_futures:
                        if self.cancel_event.is_set():
                            for rem in pending:
                                results.append(
                                    TransferResult(
                                        job=rem,
                                        success=False,
                                        cancelled=True,
                                        error="cancelled",
                                    )
                                )
                            pending.clear()
                        break

                    wait_timeout = poll_interval if preempt_cb is not None else None
                    done, _ = concurrent.futures.wait(
                        active_futures.keys(),
                        timeout=wait_timeout,
                        return_when=concurrent.futures.FIRST_COMPLETED,
                    )

                    if (
                        preempt_cb is not None
                        and not self.cancel_event.is_set()
                        and preempt_cb()
                    ):
                        self.cancel_event.set()

                    for fut in done:
                        finished_job = active_futures.pop(fut)
                        self._release_inflight(finished_job)
                        try:
                            res = fut.result()
                        except Exception as exc:  # noqa: BLE001
                            res = TransferResult(
                                job=finished_job,
                                success=False,
                                error=str(exc),
                            )
                        results.append(res)
                        if on_complete is not None and not self.cancel_event.is_set():
                            more_jobs = on_complete(res)
                            if more_jobs:
                                pending.extend(more_jobs)
        finally:
            self.busy_disks.clear()
            self.inflight_units.clear()
            if signals_installed:
                signal.signal(signal.SIGINT, old_sigint)
                signal.signal(signal.SIGTERM, old_sigterm)

        return results


__all__ = [
    "JobProgressFn",
    "OnCompleteFn",
    "PreemptFn",
    "SpindleScheduler",
    "WorkerFn",
]
