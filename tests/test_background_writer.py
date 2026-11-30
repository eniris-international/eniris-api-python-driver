"""Tests of the background telemessage writer: with maxMergedBytes, the messages
that wait while a request is in flight go out merged in the next request. When a
merged request fails, its messages are sent one by one, so that no failure costs
more messages than without merging. Also the stop and snapshot paths.

Run them from the root of the repository: python -m unittest discover -s tests
"""

import gzip
import os
import pickle
import re
import shutil
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from heapq import heappop
from unittest import mock

import requests
from requests.structures import CaseInsensitiveDict

from eniris.telemessage import Telemessage
from eniris.telemessage.writer.background import (
    BackgroundTelemessageWriter,
    BackgroundTelemessageWriterDaemon,
    TelemessageWrapper,
)

URL = "http://influx.test/write"
FIXED_PARAMS = {"u": "user", "p": "secret"}
NAMESPACE = {"db": "sgc", "rp": "rp_one_s"}
OTHER_NAMESPACE = {"db": "sgc", "rp": "rp_one_m"}
MERGED_BYTES = 4 * 1024 * 1024
WAIT_S = 5.0  # Upper bound of every wait; the tests finish far sooner


def shortPauses(atEach=lambda daemon: None):
    """The pause after a failure takes 2 ms instead of 60 to 80 s. atEach(daemon) is called at the start of each."""

    def pause(daemon, resp=None):
        atEach(daemon)
        return datetime.now(timezone.utc) + timedelta(milliseconds=2)

    return mock.patch.object(
        BackgroundTelemessageWriterDaemon,
        "_BackgroundTelemessageWriterDaemon__getEarliestNextScheduleDt",
        pause,
    )


def privateMethod(daemon, name):
    return getattr(daemon, "_BackgroundTelemessageWriterDaemon__" + name)


def message(data, parameters=None, headers=None):
    return Telemessage(
        dict(NAMESPACE if parameters is None else parameters),
        data,
        headers=None if headers is None else dict(headers),
    )


class FakeResponse:
    def __init__(self, status_code=204, text="", headers=None):
        self.status_code = status_code
        self.text = text
        self.headers = CaseInsensitiveDict(headers or {})


class FakeSession:
    """Records every post and answers with the queued responses (or raises the
    queued exceptions), then with answer(data): 204 unless a test replaces it.
    While the gate is cleared, a post blocks after it was recorded, so that a
    test can write messages while a request is in flight."""

    def __init__(self):
        self.posts = []
        self.responses = []
        self.answer = lambda data: FakeResponse()
        self.gate = threading.Event()
        self.gate.set()
        self._condition = threading.Condition()

    def post(self, url, params=None, data=None, headers=None, timeout=None):
        with self._condition:
            self.posts.append(
                {"url": url, "params": params, "data": data, "headers": headers, "timeout": timeout}
            )
            response = self.responses.pop(0) if self.responses else self.answer(data)
            self._condition.notify_all()
        self.gate.wait(WAIT_S)
        if isinstance(response, BaseException):
            raise response
        return response

    def waitForPosts(self, count):
        with self._condition:
            if not self._condition.wait_for(lambda: len(self.posts) >= count, WAIT_S):
                raise AssertionError(f"Expected {count} posts, got {len(self.posts)}")

    def datas(self):
        with self._condition:
            return [post["data"] for post in self.posts]


class BackgroundWriterTestCase(unittest.TestCase):
    def setUp(self):
        self.session = FakeSession()
        self.writers = []

    def tearDown(self):
        self.session.gate.set()
        for writer in self.writers:
            writer.daemon.close()
            writer.daemon.join(WAIT_S)
            self.assertFalse(writer.daemon.is_alive())

    def makeWriter(self, **changes):
        arguments = {
            "url": URL,
            "params": dict(FIXED_PARAMS),
            "session": self.session,
            "initialRetryDelayS": 0.05,
            "retryStatusCodes": {503},
            "maxMergedBytes": MERGED_BYTES,
        }
        arguments.update(changes)
        if arguments["maxMergedBytes"] is ...:  # Leave it to the default of the writer
            del arguments["maxMergedBytes"]
        writer = BackgroundTelemessageWriter(**arguments)
        self.writers.append(writer)
        return writer

    def flush(self, writer):
        """Wait until the writer has no messages left (a flush() with a timeout)."""
        self.assertTrue(writer.daemon._no_messages_left.wait(WAIT_S))

    def close(self, writer):
        writer.daemon.close()
        writer.daemon.join(WAIT_S)
        self.assertFalse(writer.daemon.is_alive())

    def writeWhileInFlight(self, writer, first, *others, release=True):
        """Write `first`, wait until its post is in flight, write the others, then let the post finish."""
        session = writer.daemon.session
        session.gate.clear()
        nrPosts = len(session.posts)
        writer.writeTelemessage(first)
        session.waitForPosts(nrPosts + 1)
        for other in others:
            writer.writeTelemessage(other)
        if release:
            session.gate.set()

    def nextSubId(self):
        return TelemessageWrapper._subIdCnt + 1


class TestMerging(BackgroundWriterTestCase):
    def testLoneMessageIsPostedAtOnceUnchanged(self):
        writer = self.makeWriter(authorizationHeaderFunction=lambda: "Bearer token", timeoutS=7)
        lone = message(b"m,id=1 v=1 1", headers={"X-Test": "yes"})
        start = time.monotonic()
        writer.writeTelemessage(lone)
        self.session.waitForPosts(1)
        self.assertLess(time.monotonic() - start, 1.0)
        self.flush(writer)
        self.assertEqual(len(self.session.posts), 1)
        post = self.session.posts[0]
        self.assertIs(post["data"], lone.data)
        self.assertEqual(post["url"], URL)
        self.assertEqual(post["params"], {**FIXED_PARAMS, **NAMESPACE})
        self.assertEqual(post["headers"], {"Authorization": "Bearer token", "X-Test": "yes"})
        self.assertEqual(post["timeout"], 7)

    def testMessagesWaitingDuringAPostGoOutMergedInOrder(self):
        writer = self.makeWriter(authorizationHeaderFunction=lambda: "Bearer token")
        self.writeWhileInFlight(
            writer,
            message(b"m v=0 0"),
            message(b"m v=1 1"),
            message(b"m v=2 2\n"),  # Already ends with a newline: no blank line after it
            message(b"m v=3 3"),
        )
        self.flush(writer)
        self.assertEqual(self.session.datas(), [b"m v=0 0", b"m v=1 1\nm v=2 2\nm v=3 3"])
        self.assertEqual(self.session.posts[1]["params"], {**FIXED_PARAMS, **NAMESPACE})
        self.assertEqual(self.session.posts[1]["headers"], {"Authorization": "Bearer token"})

    def testDifferentParametersAreNotMerged(self):
        writer = self.makeWriter()
        self.writeWhileInFlight(
            writer,
            message(b"first"),
            message(b"a"),
            message(b"b", parameters=OTHER_NAMESPACE),
            message(b"c"),
            message(b"d", parameters=OTHER_NAMESPACE),
        )
        self.flush(writer)
        self.assertEqual(self.session.datas(), [b"first", b"a\nc", b"b\nd"])
        self.assertEqual(
            [post["params"] for post in self.session.posts[1:]],
            [{**FIXED_PARAMS, **NAMESPACE}, {**FIXED_PARAMS, **OTHER_NAMESPACE}],
        )

    def testDifferentHeadersAreNotMergedNorReordered(self):
        writer = self.makeWriter()
        self.writeWhileInFlight(
            writer,
            message(b"first"),
            message(b"a", headers={"X-Kind": "one"}),
            message(b"b", headers={"X-Kind": "two"}),
            message(b"c", headers={"X-Kind": "one"}),
        )
        self.flush(writer)
        # c may not overtake b: they go to the same destination
        self.assertEqual(self.session.datas(), [b"first", b"a", b"b", b"c"])
        self.assertEqual(
            [post["headers"] for post in self.session.posts[1:]],
            [{"X-Kind": "one"}, {"X-Kind": "two"}, {"X-Kind": "one"}],
        )

    def testCompressedMessagesAreNotMerged(self):
        writer = self.makeWriter()
        compressed = [
            message(gzip.compress(b"m v=1 1"), headers={"Content-Encoding": "gzip"}),
            message(gzip.compress(b"m v=2 2"), headers={"Content-Encoding": "gzip"}),
            message(gzip.compress(b"m v=3 3"), headers={"content-encoding": "gzip"}),
            message(gzip.compress(b"m v=4 4"), headers={"content-encoding": "gzip"}),
        ]
        self.writeWhileInFlight(writer, message(b"first"), *compressed)
        self.flush(writer)
        posts = self.session.posts
        self.assertEqual(len(posts), 5)
        for post, sent in zip(posts[1:], compressed):
            self.assertIs(post["data"], sent.data)
            self.assertEqual(post["headers"], sent.headers)

    def testByteLimitSplitsBatchesAndAnOversizedMessageGoesAlone(self):
        writer = self.makeWriter(maxMergedBytes=21)
        a, b, c, d = (message(letter * 10) for letter in (b"a", b"b", b"c", b"d"))
        big = message(b"x" * 40)
        self.writeWhileInFlight(writer, message(b"first"), a, b, c, big, d)
        self.flush(writer)
        self.assertEqual(
            self.session.datas(),
            [
                b"first",
                a.data + b"\n" + b.data,  # 21 bytes: exactly the limit
                c.data,  # The big one does not fit and d may not overtake it
                big.data,  # Larger than the limit: alone, as before
                d.data,
            ],
        )

    def testMergingIsOffByDefaultAndWithNoneOrZero(self):
        for maxMergedBytes in (..., None, 0):
            with self.subTest(maxMergedBytes=maxMergedBytes):
                self.session = FakeSession()
                writer = self.makeWriter(maxMergedBytes=maxMergedBytes)
                self.writeWhileInFlight(writer, message(b"first"), message(b"a"), message(b"b"))
                self.flush(writer)
                self.assertEqual(self.session.datas(), [b"first", b"a", b"b"])

    def testEmptyDataAddsNoBlankLine(self):
        writer = self.makeWriter()
        self.writeWhileInFlight(writer, message(b"first"), message(b""), message(b"a"), message(b""), message(b"b"))
        self.flush(writer)
        self.assertEqual(self.session.datas(), [b"first", b"a\nb"])

    def testDataThatIsNotBytesIsNotMerged(self):
        writer = self.makeWriter()
        self.writeWhileInFlight(writer, message(b"first"), message("text"), message(b"a"), message("more"))
        self.flush(writer)
        self.assertEqual(self.session.datas(), [b"first", "text", b"a", "more"])

    def testNothingJoinsPastAMessageThatMustGoAlone(self):
        daemon = BackgroundTelemessageWriterDaemon(url=URL, maxMergedBytes=MERGED_BYTES)
        first, alone, last = (TelemessageWrapper(message(data)) for data in (b"first", b"alone", b"last"))
        alone._sendAlone = True
        daemon._pending_messages = [alone, last]  # A valid heap: in the order they were written
        takeMergeable = privateMethod(daemon, "take_mergeable")
        self.assertEqual([tmw.subId for tmw in takeMergeable(first, True)], [first.subId])
        self.assertEqual(daemon._pending_messages, [alone, last])
        # Nor does anything join the message itself
        daemon._pending_messages = [last]
        self.assertEqual([tmw.subId for tmw in takeMergeable(alone, True)], [alone.subId])

    def testMessageThatIsNotDueIsNotMerged(self):
        writer = self.makeWriter(initialRetryDelayS=30)
        self.session.responses = [FakeResponse(503, "busy", {"retry-after": "0"})]
        retried, fresh = message(b"retried"), message(b"fresh")
        with self.assertLogs(level="WARNING"):
            self.writeWhileInFlight(writer, retried)
            writer.writeTelemessage(fresh)
            self.session.waitForPosts(2)
        # The retried message waits 30 s for its retry; closing sends it at once
        self.close(writer)
        self.assertEqual(self.session.datas(), [b"retried", b"fresh", b"retried"])


class TestFailures(BackgroundWriterTestCase):
    def storeUnless(self, fails):
        """The server stores every line of a request, unless fails(data) gives another answer (or exception).
        Returns the list of stored lines."""
        stored = []

        def answer(data):
            failure = fails(data)
            if failure is None:
                stored.extend(data.split(b"\n"))
                return FakeResponse()
            return failure

        self.session.answer = answer
        return stored

    def messagesOf(self, logs, level):
        return [record.getMessage() for record in logs.records if record.levelname == level]

    def testFailedMergedRequestIsSentOneByOne(self):
        failures = {
            "retry status": FakeResponse(503, "busy", {"retry-after": "0"}),
            "other status": FakeResponse(400, "bad"),
            "unknown status": FakeResponse(599, "unknown"),
            "connection error": requests.ConnectionError("down"),
            "timeout": requests.Timeout("slow"),
            "unexpected exception": requests.exceptions.ChunkedEncodingError("the answer was cut off"),
        }
        for name, failure in failures.items():
            with self.subTest(name), shortPauses():
                self.session = FakeSession()
                writer = self.makeWriter()
                self.session.responses = [FakeResponse(), failure]
                waiting = [b"m v=%d %d" % (i, i) for i in range(20)]
                with self.assertLogs(level="WARNING") as logs:
                    self.writeWhileInFlight(writer, message(b"first"), *map(message, waiting))
                    self.flush(writer)
                datas = self.session.datas()
                self.assertEqual(datas[:2], [b"first", b"\n".join(waiting)])
                self.assertCountEqual(datas[2:], waiting)
                self.assertEqual(len(logs.records), 1)
                self.assertIn(
                    "Sending the 20 telemessages of a merged request one by one after", logs.records[0].getMessage()
                )

    def testLaterMessagesAreStillMerged(self):
        writer = self.makeWriter()
        self.session.responses = [FakeResponse(), FakeResponse(400, "bad")]
        with self.assertLogs(level="WARNING"):
            self.writeWhileInFlight(writer, message(b"first"), message(b"a"), message(b"b"), release=False)
            # Hold the merged request too, and write two more messages meanwhile
            self.session.gate, firstGate = threading.Event(), self.session.gate
            firstGate.set()
            self.session.waitForPosts(2)
            writer.writeTelemessage(message(b"c"))
            writer.writeTelemessage(message(b"d"))
            self.session.gate.set()
            self.flush(writer)
        self.assertEqual(self.session.datas(), [b"first", b"a\nb", b"a", b"b", b"c\nd"])

    def testFailedMergedRequestCostsNoRetry(self):
        writer = self.makeWriter(maximumRetries=1)
        busy = FakeResponse(503, "busy", {"retry-after": "0"})
        # The merged request fails, then both messages fail once on their own: that is their one retry
        self.session.responses = [FakeResponse(), busy, busy, busy]
        with self.assertLogs(level="WARNING") as logs:
            self.writeWhileInFlight(writer, message(b"first"), message(b"a"), message(b"b"))
            self.flush(writer)
        datas = self.session.datas()
        self.assertEqual(datas[:2], [b"first", b"a\nb"])
        self.assertCountEqual(datas[2:], [b"a", b"b", b"a", b"b"])
        self.assertEqual(self.messagesOf(logs, "ERROR"), [])

    def testAnOutageLongerThanTheRetriesLosesNothing(self):
        # With and without merging, more requests are refused than one message has tries
        for maxMergedBytes in (MERGED_BYTES, None):
            for maximumRetries, refused in ((4, 20), (10, 30)):
                with self.subTest(maxMergedBytes=maxMergedBytes, maximumRetries=maximumRetries), shortPauses():
                    self.session = FakeSession()
                    writer = self.makeWriter(
                        maxMergedBytes=maxMergedBytes, maximumRetries=maximumRetries, initialRetryDelayS=0
                    )
                    stored = self.storeUnless(lambda data: None)
                    self.session.responses = [requests.ConnectionError("down") for _ in range(refused)]
                    waiting = [b"m v=%d %d" % (i, i) for i in range(100)]
                    with self.assertLogs(level="WARNING") as logs:
                        self.writeWhileInFlight(writer, *map(message, waiting))
                        self.flush(writer)
                    self.assertCountEqual(stored, waiting)
                    self.assertEqual(self.messagesOf(logs, "ERROR"), [])

    def testABadMessageTakesNoOtherMessageDown(self):
        bad = b"m v=bad 50"
        good = [b"m v=%d %d" % (i, i) for i in range(100) if i != 50]
        failures = {
            "every try gives a retry status": FakeResponse(503, "internal error"),
            "the whole request is rejected": FakeResponse(400, "field type conflict"),
            "the request raises": ValueError("boom"),
        }
        for name, failure in failures.items():
            with self.subTest(name), shortPauses():
                self.session = FakeSession()
                writer = self.makeWriter(maximumRetries=2, initialRetryDelayS=0)
                stored = self.storeUnless(lambda data: failure if bad in data else None)
                firstSubId = self.nextSubId()
                with self.assertLogs(level="WARNING") as logs:
                    self.writeWhileInFlight(
                        writer, message(b"first"), *map(message, good[:50] + [bad] + good[50:])
                    )
                    self.flush(writer)
                self.assertCountEqual(stored, [b"first"] + good)
                # Only the bad message is dropped, with one log line about itself
                errors = self.messagesOf(logs, "ERROR")
                self.assertEqual(len(errors), 1)
                if name == "every try gives a retry status":
                    self.assertIn("Maximum number of retries exceeded", errors[0])
                else:
                    self.assertTrue(errors[0].startswith(f"Dropping telemessage {firstSubId + 51} due to"))
                if name == "the whole request is rejected":
                    self.assertTrue(errors[0].endswith(f"Request telemessage data: {bad}"))

    def testAMergedRequestThatGetsA500OnlyPausesWhenItIsTheServer(self):
        """One message can be the cause of a 500, and that message pauses all of them when it is sent on its own."""
        ok, error = FakeResponse(), FakeResponse(500, "internal error")
        cases = {
            "a 500 after a request that worked": ([ok, error], 0),
            "a 500 with a retry-after header": ([ok, FakeResponse(500, "busy", {"retry-after": "1"})], 1),
            "a 503": ([ok, FakeResponse(503, "busy")], 1),
            "a connection error": ([ok, requests.ConnectionError("down")], 1),
            "a 500 after a request that failed": ([FakeResponse(503, "busy"), error], 2),
        }
        for name, (responses, nrPauses) in cases.items():
            pauses = []
            with self.subTest(name), shortPauses(pauses.append):
                self.session = FakeSession()
                writer = self.makeWriter(retryStatusCodes={500, 503}, initialRetryDelayS=0)
                self.session.responses = list(responses)
                with self.assertLogs(level="WARNING"):
                    self.writeWhileInFlight(writer, message(b"first"), message(b"a"), message(b"b"))
                    self.flush(writer)
                datas = self.session.datas()
                self.assertEqual(datas[:2], [b"first", b"a\nb"])
                self.assertCountEqual(datas[2:], [b"a", b"b"] + ([b"first"] if responses[0] is not ok else []))
                self.assertEqual(len(pauses), nrPauses)

    def testAnEarlierFailureDoesNotCountAfterARequestThatWorked(self):
        ok, pauses = FakeResponse(), []
        with shortPauses(pauses.append):
            writer = self.makeWriter(retryStatusCodes={500, 503}, initialRetryDelayS=0)
            self.session.responses = [FakeResponse(503, "busy"), ok, ok, FakeResponse(500, "internal error")]
            with self.assertLogs(level="WARNING"):
                self.writeWhileInFlight(writer, message(b"first"))
                self.flush(writer)
                self.writeWhileInFlight(writer, message(b"second"), message(b"a"), message(b"b"))
                self.flush(writer)
        datas = self.session.datas()
        self.assertEqual(datas[:4], [b"first", b"first", b"second", b"a\nb"])
        self.assertCountEqual(datas[4:], [b"a", b"b"])
        self.assertEqual(len(pauses), 1)  # Only the 503

    def testAnOutageWith500sGetsOneRequestPerPause(self):
        pauses = []
        with shortPauses(pauses.append):
            writer = self.makeWriter(retryStatusCodes={500}, initialRetryDelayS=0)
            stored = self.storeUnless(lambda data: None)
            self.session.responses = [FakeResponse()] + [FakeResponse(500, "internal error")] * 8
            waiting = [b"m v=%d %d" % (i, i) for i in range(20)]
            with self.assertLogs(level="WARNING"):
                self.writeWhileInFlight(writer, message(b"first"), *map(message, waiting))
                self.flush(writer)
        self.assertCountEqual(stored, waiting)
        self.assertEqual(len(pauses), 7)  # Only the first 500, right after a request that worked, makes no pause

    def testAMessageThatFailedGoesAloneAndAfterTheOthers(self):
        for maxMergedBytes, expected in (
            (MERGED_BYTES, [b"failed", b"a\nb", b"failed"]),
            (None, [b"failed", b"failed"]),  # Without merging it is the first one again
        ):
            with self.subTest(maxMergedBytes=maxMergedBytes), shortPauses():
                self.session = FakeSession()
                writer = self.makeWriter(maxMergedBytes=maxMergedBytes, initialRetryDelayS=0)
                self.session.responses = [FakeResponse(503, "busy")]
                with self.assertLogs(level="WARNING"):
                    self.writeWhileInFlight(writer, message(b"failed"), message(b"a"), message(b"b"))
                    self.flush(writer)
                self.assertEqual(self.session.datas()[: len(expected)], expected)

    def testAPauseKeepsFailedMessagesAfterTheOthers(self):
        daemon = BackgroundTelemessageWriterDaemon(url=URL, maxMergedBytes=MERGED_BYTES)
        wrappers = [TelemessageWrapper(message(b"%d" % i)) for i in range(20)]
        for tmw in wrappers[:5]:
            tmw._failedAlone = True
        daemon._pending_messages = list(wrappers)  # A valid heap: in the order they were written
        daemon._earliestNextScheduleDt = datetime.now(timezone.utc) + timedelta(seconds=60)
        privateMethod(daemon, "rescheduleAll")()
        order = [heappop(daemon._pending_messages)._failedAlone for _ in wrappers]
        self.assertEqual(order, [False] * 15 + [True] * 5)

    def testABadMessagePushesNoOtherMessageOutOfTheQueue(self):
        """A message that always gets a 500 makes all messages wait at each of its tries. The queue holds the messages
        of one pause and not those of two, so that the others must go out between two pauses."""
        bad = b"m v=bad 0"
        good = [b"m v=%d %d" % (i, i) for i in range(1, 41)]
        # The bad message is the first one, or the second of a merged request
        for before in (0, 2):
            toWrite = iter(good[before:])
            with self.subTest(before=before), shortPauses(
                lambda daemon: [daemon.writeTelemessage(message(next(toWrite))) for _ in range(6)]
            ):
                self.session = FakeSession()
                writer = self.makeWriter(
                    maxHeapSize=10, maximumRetries=4, initialRetryDelayS=0, retryStatusCodes={500}
                )
                stored = self.storeUnless(
                    lambda data: FakeResponse(500, "internal error") if bad in data.split(b"\n") else None
                )
                with self.assertLogs(level="WARNING") as logs:
                    self.writeWhileInFlight(writer, *map(message, (good[:before] + [bad])))
                    self.flush(writer)
                self.assertCountEqual(stored, good[: before + 5 * 6])  # One pause per try of the bad message
                errors = self.messagesOf(logs, "ERROR")
                self.assertEqual(len(errors), 1)
                self.assertIn("Maximum number of retries exceeded", errors[0])

    def testAFullQueueDropsTheNewestMessagesOfEveryDestination(self):
        daemon = BackgroundTelemessageWriterDaemon(url=URL, maxMergedBytes=MERGED_BYTES, maxHeapSize=8)
        start = datetime.now(timezone.utc) - timedelta(seconds=60)
        wrappers = [
            TelemessageWrapper(
                message(b"%d" % i, OTHER_NAMESPACE if i % 4 == 0 else NAMESPACE),
                creationDt=start + timedelta(seconds=i),
                # The first five come from a snapshot: the subIds of an earlier process are higher
                subId=1000 + i if i < 5 else i,
            )
            for i in range(14)
        ]
        # They all waited for the same pause. The two oldest go out last: one failed on its own, one has a later retry
        daemon._earliestNextScheduleDt = start + timedelta(seconds=30)
        for tmw in wrappers:
            tmw._scheduledDt = daemon._earliestNextScheduleDt
        failed, later, *others = wrappers
        failed._sendAlone = failed._failedAlone = True
        later._scheduledDt += timedelta(days=1)
        daemon._pending_messages = [*others, failed, later]  # A valid heap: in the order they go out
        # A merged request takes the messages of one destination, sets the others aside, and fails
        batch = privateMethod(daemon, "take_mergeable")(heappop(daemon._pending_messages), True)
        self.assertGreater(len(batch), 1)
        privateMethod(daemon, "send_one_by_one")("a failure", batch)
        privateMethod(daemon, "lazy_limit_heap_size")()
        self.assertCountEqual([tmw.subId for tmw in daemon._pending_messages], [tmw.subId for tmw in others[:8]])

    def testAFullQueueIsNotSortedWithoutMerging(self):
        daemon = BackgroundTelemessageWriterDaemon(url=URL, maxHeapSize=3)
        newestFirst = [TelemessageWrapper(message(b"%d" % i)) for i in range(4)][::-1]
        for tmw in newestFirst:
            tmw._scheduledDt = daemon._earliestNextScheduleDt
        daemon._pending_messages = list(newestFirst)
        privateMethod(daemon, "lazy_limit_heap_size")()
        self.assertEqual(
            [tmw.subId for tmw in daemon._pending_messages], [tmw.subId for tmw in newestFirst[:3]]
        )

    def testAPartialWriteIsLoggedWithTheBadMessage(self):
        """InfluxDB stores the valid lines of a request, also when it answers 400 "partial write". The valid lines
        are written twice, which changes nothing; the log line shows the bad message and nothing else."""
        bad = b"m v=bad 2"
        stored = set()

        def answer(data):
            lines = data.split(b"\n")
            stored.update(line for line in lines if line != bad)
            return FakeResponse(400, "partial write") if bad in lines else FakeResponse()

        self.session.answer = answer
        writer = self.makeWriter()
        with self.assertLogs(level="WARNING") as logs:
            self.writeWhileInFlight(
                writer, message(b"first"), message(b"m v=1 1"), message(bad), message(b"m v=3 3")
            )
            self.flush(writer)
        self.assertEqual(stored, {b"first", b"m v=1 1", b"m v=3 3"})
        errors = self.messagesOf(logs, "ERROR")
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0].endswith(f"Request telemessage data: {bad}"))

    def testABodyLargerThanTheServerAcceptsIsSplit(self):
        writer = self.makeWriter()
        stored = self.storeUnless(
            lambda data: FakeResponse(413, "Request Entity Too Large") if len(data) > 50 else None
        )
        waiting = [b"m v=%d %d" % (i, i) for i in range(100)]
        with self.assertLogs(level="WARNING") as logs:
            self.writeWhileInFlight(writer, message(b"first"), *map(message, waiting))
            self.flush(writer)
        self.assertCountEqual(stored, [b"first"] + waiting)
        self.assertEqual(self.messagesOf(logs, "ERROR"), [])

    def testNonRetryableStatusOfALoneMessageLogsAsBefore(self):
        writer = self.makeWriter()
        self.session.responses = [FakeResponse(400, "bad")]
        subId = self.nextSubId()
        with self.assertLogs(level="ERROR") as logs:
            writer.writeTelemessage(message(b"m v=1 1"))
            self.session.waitForPosts(1)
            self.flush(writer)
        self.assertEqual(
            [record.getMessage() for record in logs.records],
            [
                f"Dropping telemessage {subId} due to response with status code 400 (Bad Request): bad. "
                "Request telemessage data: b'm v=1 1'"
            ],
        )

    def testUnexpectedExceptionDropsALoneMessage(self):
        writer = self.makeWriter()
        self.session.responses = [ValueError("boom")]
        subId = self.nextSubId()
        with self.assertLogs(level="ERROR") as logs:
            writer.writeTelemessage(message(b"a"))
            self.session.waitForPosts(1)
            self.flush(writer)
        self.assertEqual(self.session.datas(), [b"a"])
        self.assertEqual(
            self.messagesOf(logs, "ERROR"), [f"Dropping telemessage {subId} due to unexpected exception"]
        )


class TestStopAndSnapshots(BackgroundWriterTestCase):
    def stopDuringAFailingPost(self, *responses):
        """Stop while the post of m1 is in flight. It fails, so that all messages have to wait 30 s; the next posts
        get the given responses. Returns the log lines and the data of every post."""
        writer = self.makeWriter(maximumRetries=5)
        self.session.responses = [FakeResponse(503, "busy", {"retry-after": "30"}), *responses]
        with self.assertLogs(level="WARNING") as logs:
            self.writeWhileInFlight(
                writer,
                message(b"m1"),
                message(b"m2"),
                message(b"m3", parameters=OTHER_NAMESPACE),
                message(b"m4"),
                release=False,
            )
            writer.daemon.close()
            self.session.gate.set()
            writer.daemon.join(WAIT_S)
        self.assertFalse(writer.daemon.is_alive())
        return [record.getMessage() for record in logs.records], self.session.datas()

    def testStopWithoutSnapshotFolderSendsEverythingMergedOnce(self):
        # At a stop the schedule is ignored. m1 failed on its own, so it goes alone
        lines, datas = self.stopDuringAFailingPost()
        self.assertEqual(datas[0], b"m1")
        self.assertCountEqual([sorted(data.split(b"\n")) for data in datas[1:]], [[b"m2", b"m4"], [b"m3"], [b"m1"]])
        self.assertEqual(len(lines), 1)  # Only the warning of the post that failed before the stop

    def testStopTriesTheMessagesOfAFailedMergedRequestOnceMore(self):
        busy = FakeResponse(503, "busy", {"retry-after": "30"})
        lines, datas = self.stopDuringAFailingPost(*[busy] * 5)
        self.assertEqual(datas[0], b"m1")
        self.assertCountEqual(
            [sorted(data.split(b"\n")) for data in datas[1:]],
            [[b"m2", b"m4"], [b"m1"], [b"m2"], [b"m3"], [b"m4"]],
        )
        # All of them are dropped after that one try
        self.assertEqual(len([line for line in lines if "Maximum number of retries exceeded" in line]), 4)

    def testSnapshotHoldsOnePicklePerOriginalMessage(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, True)
        writer = self.makeWriter(snapshotFolder=folder, minimumSnaphotAgeS=0)
        self.session.responses = [FakeResponse(), FakeResponse(503, "busy", {"retry-after": "30"})]
        a, b = message(b"m v=1 1"), message(b"m v=2 2")
        with self.assertLogs(level="WARNING"):
            self.writeWhileInFlight(writer, message(b"first"), a, b)
            self.session.waitForPosts(2)
            self.close(writer)
        self.assertEqual(self.session.datas(), [b"first", b"m v=1 1\nm v=2 2"])
        filenames = sorted(os.listdir(folder))
        self.assertEqual(len(filenames), 2)
        self.assertTrue(all(re.match(r"[^_]*_subId_\d+\.pickle$", name) for name in filenames))
        stored = []
        for name in filenames:
            with open(os.path.join(folder, name), "rb") as file:
                stored.append(pickle.load(file))
        self.assertEqual(sorted(telemessage.data for telemessage in stored), [a.data, b.data])

        # A new writer on the same folder sends them, merged, and removes the snapshots at its close
        session = FakeSession()
        restarted = self.makeWriter(snapshotFolder=folder, minimumSnaphotAgeS=0, session=session)
        session.waitForPosts(1)
        self.close(restarted)
        self.assertEqual([sorted(data.split(b"\n")) for data in session.datas()], [[a.data, b.data]])
        self.assertEqual(os.listdir(folder), [])


if __name__ == "__main__":
    unittest.main()
