"""Tests of the background telemessage writer: the messages that wait while a
request is in flight go out merged in the next request, retries and drops still
act per original message, and the stop and snapshot paths keep working.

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

import requests
from requests.structures import CaseInsensitiveDict

from eniris.telemessage import Telemessage
from eniris.telemessage.writer.background import (
    LOGGED_DATA_MAX_BYTES,
    BackgroundTelemessageWriter,
    TelemessageWrapper,
)

URL = "http://influx.test/write"
FIXED_PARAMS = {"u": "user", "p": "secret"}
NAMESPACE = {"db": "sgc", "rp": "rp_one_s"}
OTHER_NAMESPACE = {"db": "sgc", "rp": "rp_one_m"}
WAIT_S = 5.0  # Upper bound of every wait; the tests finish far sooner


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
    queued exceptions), then with 204. While the gate is cleared, a post blocks
    after it was recorded, so that a test can write messages while a request is
    in flight."""

    def __init__(self):
        self.posts = []
        self.responses = []
        self.gate = threading.Event()
        self.gate.set()
        self._condition = threading.Condition()

    def post(self, url, params=None, data=None, headers=None, timeout=None):
        with self._condition:
            self.posts.append(
                {"url": url, "params": params, "data": data, "headers": headers, "timeout": timeout}
            )
            response = self.responses.pop(0) if self.responses else FakeResponse()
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
        }
        arguments.update(changes)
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

    def testMergingDisabled(self):
        for maxMergedBytes in (None, 0):
            with self.subTest(maxMergedBytes=maxMergedBytes):
                self.session = FakeSession()
                writer = self.makeWriter(maxMergedBytes=maxMergedBytes)
                self.writeWhileInFlight(writer, message(b"first"), message(b"a"), message(b"b"))
                self.flush(writer)
                self.assertEqual(self.session.datas(), [b"first", b"a", b"b"])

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
    def testRetryableStatusResendsEveryMessageOfTheBatch(self):
        writer = self.makeWriter()
        self.session.responses = [FakeResponse(), FakeResponse(503, "busy", {"retry-after": "0"})]
        waiting = [message(b"m v=%d %d" % (i, i)) for i in range(20)]
        with self.assertLogs(level="WARNING") as logs:
            self.writeWhileInFlight(writer, message(b"first"), *waiting)
            self.flush(writer)
        # Retried together, and merged again in the order they were written
        merged = b"\n".join(sent.data for sent in waiting)
        self.assertEqual(self.session.datas(), [b"first", merged, merged])
        self.assertEqual(len(logs.records), 1)
        self.assertIn("Retrying request for 20 telemessages", logs.records[0].getMessage())

    def testRetryKeepsTheRetryCountOfEachMessage(self):
        writer = self.makeWriter(maximumRetries=1)
        self.session.responses = [
            FakeResponse(503, "busy", {"retry-after": "0.3"}),
            FakeResponse(503, "busy", {"retry-after": "0"}),
        ]
        firstSubId = self.nextSubId()
        with self.assertLogs(level="WARNING") as logs:
            # The first message fails alone; the second one waits for the retry-after and joins its retry
            self.writeWhileInFlight(writer, message(b"older"), message(b"newer"))
            self.flush(writer)
        # The older message had its one retry: dropped. The newer one is tried once more, alone.
        self.assertEqual(self.session.datas(), [b"older", b"older\nnewer", b"newer"])
        errors = [record.getMessage() for record in logs.records if record.levelname == "ERROR"]
        self.assertEqual(len(errors), 1)
        self.assertIn("Maximum number of retries exceeded", errors[0])
        warnings = [record.getMessage() for record in logs.records if record.levelname == "WARNING"]
        self.assertEqual(
            [warning.split(" after ")[0] for warning in warnings],
            [f"Retrying request for tmw {firstSubId}", f"Retrying request for tmw {firstSubId + 1}"],
        )

    def testConnectionErrorKeepsTheBatchPending(self):
        writer = self.makeWriter()
        self.session.responses = [FakeResponse(), requests.ConnectionError("down")]
        with self.assertLogs(level="WARNING"):
            self.writeWhileInFlight(writer, message(b"first"), message(b"a"), message(b"b"))
            self.session.waitForPosts(2)
            # A connection error delays every message by 60 to 80 s; closing sends them at once, merged
            self.close(writer)
        self.assertEqual(self.session.datas(), [b"first", b"a\nb", b"a\nb"])

    def testNonRetryableStatusDropsTheBatchWithOneShortLogLine(self):
        writer = self.makeWriter()
        self.session.responses = [FakeResponse(), FakeResponse(400, "partial write: unable to parse")]
        longLine = b"m,id=" + b"x" * 3000 + b" v=1 1"
        firstSubId = self.nextSubId()
        with self.assertLogs(level="ERROR") as logs:
            self.writeWhileInFlight(writer, message(b"first"), message(longLine), message(b"m v=2 2"))
            self.flush(writer)
        self.assertEqual(self.session.datas(), [b"first", longLine + b"\nm v=2 2"])
        self.assertEqual(len(logs.records), 1)
        line = logs.records[0].getMessage()
        self.assertIn(f"Dropping 2 telemessages ({firstSubId + 1}, {firstSubId + 2})", line)
        self.assertIn("status code 400 (Bad Request): partial write: unable to parse.", line)
        leftOut = len(longLine) + len(b"\nm v=2 2") - LOGGED_DATA_MAX_BYTES
        self.assertIn(f"({leftOut} more bytes left out)", line)
        self.assertNotIn("v=2 2", line)
        self.assertLess(len(line), LOGGED_DATA_MAX_BYTES + 500)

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

    def testUnexpectedExceptionDropsTheBatch(self):
        writer = self.makeWriter()
        self.session.responses = [FakeResponse(), ValueError("boom")]
        firstSubId = self.nextSubId()
        with self.assertLogs(level="ERROR") as logs:
            self.writeWhileInFlight(writer, message(b"first"), message(b"a"), message(b"b"))
            self.flush(writer)
        self.assertEqual(self.session.datas(), [b"first", b"a\nb"])
        self.assertEqual(
            [record.getMessage() for record in logs.records],
            [f"Dropping 2 telemessages ({firstSubId + 1}, {firstSubId + 2}) due to unexpected exception"],
        )


class TestStopAndSnapshots(BackgroundWriterTestCase):
    def testStopWithoutSnapshotFolderSendsEverythingMergedOnce(self):
        writer = self.makeWriter(maximumRetries=5)
        self.session.responses = [
            FakeResponse(503, "busy", {"retry-after": "30"}),
            FakeResponse(503, "busy", {"retry-after": "30"}),
        ]
        with self.assertLogs(level="WARNING") as logs:
            self.writeWhileInFlight(
                writer,
                message(b"m1"),
                message(b"m2"),
                message(b"m3", parameters=OTHER_NAMESPACE),
                message(b"m4"),
                release=False,
            )
            # Stop while the first post is in flight: it fails, and every message would wait 30 s
            writer.daemon.close()
            self.session.gate.set()
            writer.daemon.join(WAIT_S)
        self.assertFalse(writer.daemon.is_alive())
        # At a stop the schedule is ignored and each message is tried once, merged
        self.assertEqual(self.session.datas(), [b"m1", b"m1\nm2\nm4", b"m3"])
        errors = [record.getMessage() for record in logs.records if record.levelname == "ERROR"]
        self.assertEqual(len(errors), 1)
        self.assertIn("Maximum number of retries exceeded, dropping 3 telemessages", errors[0])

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
        self.assertEqual(session.datas(), [b"m v=1 1\nm v=2 2"])
        self.assertEqual(os.listdir(folder), [])


if __name__ == "__main__":
    unittest.main()
