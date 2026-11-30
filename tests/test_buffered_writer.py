"""Tests of the buffered point writers: the age of a buffer is measured on the
monotonic clock, so that a step of the wall clock (an NTP correction after boot, a
manual change) neither holds the points back nor releases them early.

Run with: python -m pytest tests/test_buffered_writer.py
"""

import threading
import time
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import mock

import eniris.point.writer.buffered as buffered
from eniris.point import Point
from eniris.point.writer import (
    BufferedPointToTelemessageWriter,
    NaiveBufferedPointToTelemessageWriter,
)
from eniris.telemessage import Telemessage
from eniris.telemessage.writer import TelemessageWriter

NAMESPACE = {"database": "db", "retentionPolicy": "rp"}
ONE_HOUR_S = 3600.0
# How long a test waits for something that should happen; generous, so that a busy
# machine does not fail a test, and far below the hour that a stepped clock would cost
PATIENCE_S = 10.0


def makePoint(second: int) -> Point:
    return Point(
        NAMESPACE,
        "status",
        datetime(2026, 1, 1, 0, 0, second, tzinfo=timezone.utc),
        {"id": "device"},
        {"code": second},
    )


class RecordingWriter(TelemessageWriter):
    """Keeps the telemessages it gets; `written` is set at the first one"""

    def __init__(self):
        self.messages: "list[Telemessage]" = []
        self.written = threading.Event()

    def writeTelemessage(self, message: Telemessage):
        self.messages.append(message)
        self.written.set()

    def close(self):
        pass

    def lines(self) -> "list[bytes]":
        return [line for message in self.messages for line in message.data.split(b"\n")]


class Clocks:
    """Stands in for the wall clock (datetime.now, time.time) and the monotonic clock
    of the buffered module. Real: both run with the real clocks, the wall clock
    shifted by wallStepS. Frozen: both stand still until the test moves them."""

    def __init__(self, frozen: bool):
        self.frozen = frozen
        self.wallStepS = 0.0
        self._frozenWallS = time.time()
        self.frozenMonotonicS = 1000.0

    def wallTime(self) -> float:
        return (self._frozenWallS if self.frozen else time.time()) + self.wallStepS

    def monotonic(self) -> float:
        return self.frozenMonotonicS if self.frozen else time.monotonic()

    def patch(self):
        clocks = self

        class ClockDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.fromtimestamp(clocks.wallTime(), tz)

        return mock.patch.multiple(
            buffered,
            datetime=ClockDatetime,
            time=SimpleNamespace(time=self.wallTime, monotonic=self.monotonic),
        )


class TestBufferedWriter(unittest.TestCase):
    """BufferedPointToTelemessageWriter: its own thread writes a buffer once it is
    lingerTimeS old. The thread waits on the real clock, so the monotonic clock stays
    real here and only the wall clock steps."""

    def setUp(self):
        self.clocks = Clocks(frozen=False)
        self.enterContext(self.clocks.patch())
        self.output = RecordingWriter()

    def makeWriter(self, lingerTimeS: float) -> BufferedPointToTelemessageWriter:
        writer = BufferedPointToTelemessageWriter(self.output, lingerTimeS=lingerTimeS)
        # Cleanups run in reverse order: the writer stops before the clocks are restored
        self.addCleanup(writer.close)
        return writer

    def writeThenStepTheWallClock(self, writer, stepS: float):
        """Write a point, then step the wall clock, before the writer's thread looks at
        the new buffer: it waits for this lock (reentrant, so writePoints can take it)"""
        with writer.pointBufferDict._lock:  # pylint: disable=protected-access
            writer.writePoints([makePoint(1)])
            self.clocks.wallStepS = stepS

    def test_a_wall_clock_step_back_does_not_hold_the_points(self):
        writer = self.makeWriter(lingerTimeS=0.2)
        startS = time.monotonic()
        self.writeThenStepTheWallClock(writer, -ONE_HOUR_S)
        self.assertTrue(self.output.written.wait(PATIENCE_S))
        self.assertGreaterEqual(time.monotonic() - startS, 0.2)
        self.assertEqual(len(self.output.messages), 1)
        self.assertEqual(len(self.output.lines()), 1)

    def test_a_wall_clock_step_forward_does_not_release_the_points_early(self):
        writer = self.makeWriter(lingerTimeS=0.5)
        startS = time.monotonic()
        self.writeThenStepTheWallClock(writer, ONE_HOUR_S)
        self.assertTrue(self.output.written.wait(PATIENCE_S))
        self.assertGreaterEqual(time.monotonic() - startS, 0.5)
        self.assertEqual(len(self.output.lines()), 1)

    def test_the_points_of_the_linger_go_out_together(self):
        writer = self.makeWriter(lingerTimeS=0.3)
        writer.writePoints([makePoint(1)])
        writer.writePoints([makePoint(2)])
        self.assertTrue(self.output.written.wait(PATIENCE_S))
        self.assertEqual(len(self.output.messages), 1)
        self.assertEqual(len(self.output.lines()), 2)

    def test_close_writes_what_waits(self):
        writer = self.makeWriter(lingerTimeS=ONE_HOUR_S)
        writer.writePoints([makePoint(1)])
        writer.close()
        self.assertEqual(len(self.output.lines()), 1)


class TestNaiveBufferedWriter(unittest.TestCase):
    """NaiveBufferedPointToTelemessageWriter: a writePoints call writes the buffers
    that are lingerTimeS old. It has no thread, so both clocks are frozen and moved by
    the test."""

    def setUp(self):
        self.clocks = Clocks(frozen=True)
        self.enterContext(self.clocks.patch())
        self.output = RecordingWriter()

    def makeWriter(self, lingerTimeS: float) -> NaiveBufferedPointToTelemessageWriter:
        writer = NaiveBufferedPointToTelemessageWriter(self.output, lingerTimeS=lingerTimeS)
        self.addCleanup(writer.close)
        return writer

    def test_a_wall_clock_step_back_does_not_hold_the_points(self):
        writer = self.makeWriter(lingerTimeS=60)
        writer.writePoints([makePoint(1)])
        self.clocks.wallStepS = -ONE_HOUR_S
        self.clocks.frozenMonotonicS += 61
        writer.writePoints([makePoint(2)])
        self.assertEqual(len(self.output.messages), 1)
        self.assertEqual(len(self.output.lines()), 2)

    def test_a_wall_clock_step_forward_does_not_release_the_points_early(self):
        writer = self.makeWriter(lingerTimeS=60)
        writer.writePoints([makePoint(1)])
        self.clocks.wallStepS = ONE_HOUR_S
        self.clocks.frozenMonotonicS += 1
        writer.writePoints([makePoint(2)])
        self.assertEqual(self.output.messages, [])
        self.clocks.frozenMonotonicS += 60
        writer.writePoints([makePoint(3)])
        self.assertEqual(len(self.output.messages), 1)
        self.assertEqual(len(self.output.lines()), 3)

    def test_a_zero_linger_passes_the_points_through_at_once(self):
        # Also when no clock moved between creating the buffer and checking its age
        writer = self.makeWriter(lingerTimeS=0)
        writer.writePoints([makePoint(1)])
        self.assertEqual(len(self.output.lines()), 1)
        writer.writePoints([makePoint(2)])
        self.assertEqual(len(self.output.messages), 2)


if __name__ == "__main__":
    unittest.main()
