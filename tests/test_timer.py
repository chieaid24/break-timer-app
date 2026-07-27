from __future__ import annotations

import threading
import time
import unittest
from datetime import UTC, datetime, timedelta

from productivity_timer.timer import ReminderTimer


class ReminderTimerTests(unittest.TestCase):
    def test_start_schedules_and_success_records_real_trigger(self) -> None:
        notified = threading.Event()
        timer = ReminderTimer(timedelta(milliseconds=30), notified.set)
        self.addCleanup(timer.shutdown)

        before = datetime.now().astimezone()
        timer.start()
        started = timer.snapshot

        self.assertTrue(started.running)
        self.assertIsNotNone(started.next_trigger)
        self.assertGreaterEqual(started.next_trigger, before)
        self.assertTrue(notified.wait(1))
        self.assertTrue(
            self._wait_for(lambda: timer.snapshot.last_triggered is not None)
        )
        triggered = timer.snapshot
        self.assertGreaterEqual(triggered.last_triggered, before)
        self.assertIsNotNone(triggered.next_trigger)

    def test_pause_hides_next_but_keeps_it_paused(self) -> None:
        notified = threading.Event()
        timer = ReminderTimer(timedelta(milliseconds=150), notified.set)
        self.addCleanup(timer.shutdown)

        timer.start()
        timer.pause()
        paused = timer.snapshot

        self.assertFalse(paused.running)
        self.assertIsNone(paused.next_trigger)
        self.assertFalse(notified.wait(0.25))

    def test_resume_keeps_the_pending_trigger(self) -> None:
        timer = ReminderTimer(timedelta(seconds=10), lambda: None)
        self.addCleanup(timer.shutdown)

        timer.start()
        scheduled = timer.snapshot.next_trigger
        timer.pause()

        timer.start()
        resumed = timer.snapshot

        self.assertTrue(resumed.running)
        self.assertEqual(resumed.next_trigger, scheduled)

    def test_resume_after_target_passed_starts_a_fresh_interval(self) -> None:
        timer = ReminderTimer(timedelta(milliseconds=80), lambda: None)
        self.addCleanup(timer.shutdown)

        timer.start()
        target = timer.snapshot.next_trigger
        timer.pause()
        time.sleep(0.12)  # let the pending target elapse

        resumed_at = datetime.now(UTC)
        timer.start()
        resumed = timer.snapshot

        self.assertTrue(resumed.running)
        self.assertGreater(resumed.next_trigger, target)
        self.assertGreaterEqual(
            resumed.next_trigger,
            resumed_at + timedelta(milliseconds=70),
        )

    def test_failure_does_not_record_last_and_worker_survives(self) -> None:
        first_attempt = threading.Event()
        recovered = threading.Event()
        attempts = 0

        def notify() -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                first_attempt.set()
                raise RuntimeError("expected test failure")
            recovered.set()

        timer = ReminderTimer(timedelta(milliseconds=40), notify)
        self.addCleanup(timer.shutdown)
        with self.assertLogs("productivity_timer.timer", level="ERROR") as logs:
            timer.start()

            self.assertTrue(first_attempt.wait(1))
            self.assertIsNone(timer.snapshot.last_triggered)
            self.assertTrue(recovered.wait(1))
            self.assertTrue(
                self._wait_for(lambda: timer.snapshot.last_triggered is not None)
            )
        self.assertIn("Reminder notification failed", logs.output[0])

    def test_preserves_persisted_last_trigger(self) -> None:
        previous = datetime(2026, 7, 12, 8, 30, tzinfo=UTC)
        timer = ReminderTimer(timedelta(hours=1), lambda: None, last_triggered=previous)
        self.addCleanup(timer.shutdown)

        self.assertEqual(timer.snapshot.last_triggered, previous)

    def test_interval_change_restarts_running_countdown(self) -> None:
        timer = ReminderTimer(timedelta(seconds=1), lambda: None)
        self.addCleanup(timer.shutdown)
        timer.start()
        original_next = timer.snapshot.next_trigger

        changed_at = datetime.now(UTC)
        timer.set_interval(timedelta(seconds=3))
        updated = timer.snapshot

        self.assertTrue(updated.running)
        self.assertGreater(updated.next_trigger, original_next)
        self.assertGreaterEqual(
            updated.next_trigger,
            changed_at + timedelta(seconds=2.9),
        )

    def test_interval_change_does_not_resume_paused_timer(self) -> None:
        timer = ReminderTimer(timedelta(seconds=1), lambda: None)
        self.addCleanup(timer.shutdown)
        timer.start()
        timer.pause()

        timer.set_interval(timedelta(seconds=3))

        self.assertFalse(timer.snapshot.running)
        self.assertIsNone(timer.snapshot.next_trigger)

    def test_shutdown_is_idempotent_and_prevents_restart(self) -> None:
        timer = ReminderTimer(timedelta(seconds=1), lambda: None)
        timer.shutdown()
        timer.shutdown()

        with self.assertRaisesRegex(RuntimeError, "shut down"):
            timer.start()

    @staticmethod
    def _wait_for(predicate: object, timeout: float = 1) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.005)
        return False


if __name__ == "__main__":
    unittest.main()
