from typing import Callable, ClassVar, Optional, Union
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass
import math
from threading import Lock, RLock, Thread, Event
from heapq import heapify, heappop, heappush
import logging
from http import HTTPStatus
import os
import re
import pickle
from time import time
import random

import requests

from eniris.driver import DEFAULT_RETRY_CODES
from eniris.telemessage import Telemessage
from eniris.telemessage.writer.writer import TelemessageWriter


@dataclass
class TelemessageWrapper:
    telemessage: Telemessage
    creationDt: datetime
    subId: int
    _subIdCntLock: ClassVar[Lock] = Lock()
    _subIdCnt: ClassVar[int] = 0
    
    @staticmethod
    def incrementSubId():
        with TelemessageWrapper._subIdCntLock:
            TelemessageWrapper._subIdCnt += 1
            return TelemessageWrapper._subIdCnt

    def __init__(
        self,
        telemessage: Telemessage,
        creationDt: Optional[datetime] = None,
        subId: Optional[int] = None,
    ):
        self.telemessage = telemessage
        self.creationDt = (
            datetime.now(timezone.utc) if creationDt is None else creationDt
        )
        self._scheduledDt = self.creationDt
        self.subId = TelemessageWrapper.incrementSubId() if subId is None else subId
        self._retryNr = 0
        # Set once a merged request with this telemessage failed, or it failed on its own: it is never merged again
        self._sendAlone = False
        # Set once this telemessage failed on its own: it goes after the others that are scheduled at the same moment.
        # Only set when the writer merges messages, like _sendAlone
        self._failedAlone = False

    # Note, we assume that no other threads are trying to modify the
    # scheduledDt or failedAlone when comparing elements
    def __lt__(self, other):
        return (self._scheduledDt, self._failedAlone) < (other._scheduledDt, other._failedAlone)

    # Note, we assume that no other threads are trying to modify the
    # scheduledDt or failedAlone when comparing elements
    def __eq__(self, other):
        return (self._scheduledDt, self._failedAlone) == (other._scheduledDt, other._failedAlone)
    

class BackgroundTelemessageWriter(TelemessageWriter):
    """Write telemessages (telemetry messages) to a specific endpoint
    in a non-blocking fashion: using this class to write messages will
    add the message to a LIFO (last-in-first-out) queue.
    This queue is server by a signle worker thread, which also take
    care of message retries. To avoid dataloss in case of unexpected shutdowns,
    Messages which remain unsent can be snapshotted a specific folder.
    The snapshots will be reloaded when the service starts again.
    
    If there is a snapshotFolder and the writer is closed or destroyed, then
    all pending messages will be snapshotted at closure. If there isn't, all
    messages will be written immediately, and dropped at a failure.

    With maxMergedBytes set, messages that are waiting while a request is in
    flight are sent together: the worker joins the data of the waiting messages
    for the same destination into one request. It never waits for more messages.

    Args:
        snapshotFolder (str, optional): Folder where snapshots will be stored.\
            This must be unique for this instance! Don't let to instances write
            to the same folder.
        minimumSnaphotAgeS (float, optional): Minimum time telemessages must be\
            in memory before they are snapshotted. Defaults to 60.0 seconds.
        snapshotPeriodS (float, optional): How often the snapshot service will\
            take snapshots. If the service is shut down, this is the maximum 
            data loss period. Defaults to 3600.0 seconds.
        url (str, optional): The url to which the Telemessages will be posted.\
            Defaults to https://neodata-ingress.eniris.be/v1/telemetry
        params (dict[str, str], optional): A dictionary with fixed parameters which\
            should be included in each request. Defaults to an empty dictionary
        authorizationHeaderFunction (Callable|None, optional): A function returning\
            a valid authorization header, if None no authorization header is\
            attached to the request. Defaults to None
        timeoutS (int, optional): Request timeout in seconds. Defaults to 60
        session (requests.Session, optional): A session object to use for all
            calls. If None, a requests.Session without extra options is created.\
            Defaults to None
        maximumRetries (int, optional): How many times to try again in case of a\
            failure. Defaults to 4
        initialRetryDelayS (int, optional): The initial delay between successive\
            retries in seconds. Defaults to 1
        maximumRetryDelayS (int, optional): The maximum delay between successive\
            retries in seconds. Defaults to 60
        retryStatusCodes (set[int], optional): A set of all response code for which\
            a retry attempt must be made. Defaults to {429, 500, 503}
        maxHeapSize (int, optional): Maximum amount of items that may be on the heap.
        threadNameSuffix (str, optional): A suffix to add to the thread name.
        maxMergedBytes (int|None, optional): When the worker takes the next\
            message, it also takes every other message that is due and has the\
            same parameters and headers, joins their data with newlines and\
            sends them in one request of at most this many bytes. A message\
            that is alone goes out at once: nothing waits for more messages.\
            Messages with a Content-Encoding header (e.g. gzip) are never\
            merged, and a single message larger than this is sent alone.\
            When a merged request fails, its messages are sent one by one. The\
            failed merged request does not count as a try of its messages, so\
            retries and drops act per message, as without merging.\
            One message can be the cause of a status code 500. A merged request\
            that gets it right after a request that worked, and without a\
            retry-after header, makes no other message wait. A message that\
            failed on its own goes after the others that wait until the same\
            moment, so that it does not hold them up at every retry.\
            Keep the limit far below what the server can store within its own\
            write timeout: a request that takes longer fails, and later\
            messages can be merged into one that is just as large.\
            Only set this when the endpoint accepts several lines of line\
            protocol in one request, and every line has a timestamp: a server\
            that fills in the time gives all lines of a request the same one,\
            so that lines of the same series overwrite each other.\
            Defaults to None: no merging (0 does the same).
    """

    def __init__(
        self,
        snapshotFolder: "str|None" = None,
        minimumSnaphotAgeS: float = 60.0,
        snapshotPeriodS: float = 3600.0,
        url: str = "https://neodata-ingress.eniris.be/v1/telemetry",
        params: "Optional[dict[str, str|int]]" = None,
        authorizationHeaderFunction: "Callable|None" = None,
        timeoutS: float = 60,
        session: Optional[requests.Session] = None,
        maximumRetries: int = 4,
        initialRetryDelayS: int = 1,
        maximumRetryDelayS: int = 60,
        retryStatusCodes: "Optional[set[int|HTTPStatus]]" = None,
        maxHeapSize: Optional[int] = None,
        threadNameSuffix: str = "",
        maxMergedBytes: Optional[int] = None,
        **kwargs
    ):
        self.daemon = BackgroundTelemessageWriterDaemon(
                snapshotFolder,
                minimumSnaphotAgeS,
                snapshotPeriodS,
                url,
                params,
                authorizationHeaderFunction,
                timeoutS,
                session,
                maximumRetries,
                initialRetryDelayS,
                maximumRetryDelayS,
                retryStatusCodes,
                maxHeapSize,
                threadNameSuffix,
                maxMergedBytes,
                **kwargs
            )
        self.daemon.start()
            

    def writeTelemessage(self, message: Telemessage):
        """
        Write a single telemetry message to the API
        """
        self.daemon.writeTelemessage(message)
        
    def close(self):
        self.daemon.close()
        self.daemon.join()
        
        
    def __del__(self):
        self.close()
            
            
class BackgroundTelemessageWriterDaemon(Thread):
    """The worker thread of a BackgroundTelemessageWriter, see that class for the arguments."""
    
    def __init__(
        self,
        snapshotFolder: "str|None" = None,
        minimumSnaphotAgeS: float = 60.0,
        snapshotPeriodS: float = 3600.0,
        url: str = "https://neodata-ingress.eniris.be/v1/telemetry",
        params: "Optional[dict[str, str|int]]" = None,
        authorizationHeaderFunction: "Callable|None" = None,
        timeoutS: float = 60,
        session: Optional[requests.Session] = None,
        maximumRetries: int = 4,
        initialRetryDelayS: int = 1,
        maximumRetryDelayS: int = 60,
        retryStatusCodes: "Optional[set[int|HTTPStatus]]" = None,
        maxHeapSize: Optional[int] = None,
        threadNameSuffix: str = "",
        maxMergedBytes: Optional[int] = None,
        **kwargs
    ):
        if threadNameSuffix != "":
            threadNameSuffix = "-" + threadNameSuffix
        super().__init__(
            name="bg-telemessage-writer-" + threadNameSuffix
        )
        
        self.url = url
        self.authorizationHeaderFunction = authorizationHeaderFunction
        self.session = requests.Session() if session is None else session
        self.timeoutS = timeoutS
        self.params = {} if params is None else params
        self.retryStatusCodes: "set[int|HTTPStatus]" = (
            DEFAULT_RETRY_CODES if retryStatusCodes is None else retryStatusCodes
        )
        
        self.maximumRetries = maximumRetries
        self.initialRetryDelayS = initialRetryDelayS
        self.maximumRetryDelayS = maximumRetryDelayS
        
        self._lock = RLock()
        self._stop_signal = Event()
        self._has_new_messages_or_stop = Event()        # At a stop, both self._stop and self._has_new_messages_or_stop are set!
        self._max_heap_size = maxHeapSize
        # None: waiting messages are not merged
        self._max_merged_bytes: "int|None" = (
            maxMergedBytes if maxMergedBytes is not None and maxMergedBytes > 0 else None
        )
        
        self._snapshot_folder = snapshotFolder                
        self._min_snapshot_age_s = minimumSnaphotAgeS
        self._snapshot_period_s = snapshotPeriodS
        self._next_snapshot_moment = time() + self._snapshot_period_s
        if snapshotFolder is None:
            self._new_messages: "list[TelemessageWrapper]" = []
        else:
            self._new_messages: "list[TelemessageWrapper]" = self.__loadSnapshots(snapshotFolder)
            if len(self._new_messages) > 0:
                self._has_new_messages_or_stop.set()
            
        self._earliestNextScheduleDt:"datetime" = datetime.now(timezone.utc)
        self._pending_messages:"list[TelemessageWrapper]" = []      # This will function as our heap
        self._last_request_failed = False       # Whether the previous request failed in a way that allows a new try
        self._no_messages_left = Event()
        self._no_messages_left.set()
        
        
            
    def writeTelemessage(self, message: Telemessage):
        """
        Write a single telemetry message to the API
        """
        with self._lock:
            self._new_messages.append(TelemessageWrapper(message))
            self._has_new_messages_or_stop.set()
            self._no_messages_left.clear()


    def flush(self):
        """Wait until there are no pending messages left"""
        self._no_messages_left.wait()
        
        
    def close(self, blocking:bool=False):
        """
        Closes the BackgroundTelemessageWriter.
        Pending messages will be flushed.
        After closing the BackgroundTelemessageWriter will no longer send messages.
        """
        self._stop_signal.set()        # Set the stop event first!
        self._has_new_messages_or_stop.set()
        if blocking:
            self._no_messages_left.wait()
        
    
    def stop(self):
        """A method to stop the daemon thread."""
        self.close()
        
        
    def __del__(self):
        self.close()
   
        
    def __loadSnapshots(self, snapshot_folder:str) -> "list[TelemessageWrapper]":
        if not os.path.exists(snapshot_folder):
            return []
        try:
            existing_snapshot_filenames = set(os.listdir(snapshot_folder))
        except Exception as e:
            logging.error(f"Failed reading content of snapshot folder {snapshot_folder}!")
            return []
        
        result:"list[TelemessageWrapper]" = []
        for filename in existing_snapshot_filenames:
            match = re.match(
                r"([^_]*)_subId_([^_]*).pickle", filename
            )
            if not match:
                continue
            snapshotPath = os.path.join(snapshot_folder, filename)
            try:
                with open(snapshotPath, "rb") as file:
                    telemessage: Telemessage = pickle.load(file)
                creationDt = datetime.strptime(f"{match.group(1)}+00:00", "%Y%m%dT%H%M%S%f%z")
                subId = int(match.group(2))
                result.append(TelemessageWrapper(telemessage, creationDt, subId))
            except Exception as e:
                logging.error(f"Failed loading snapshot {snapshotPath}. Exception: {e}")
        return result
    
         
    def run(self):
        while True:
            # Get the next message, together with the waiting messages that can go in the same request
            batch = self.__get_next()
            # batch will be None if everything has been send and there is a "stop" signal.
            # So write the pending messages to disk and end the worker
            if batch is None:
                self.__take_snapshot()
                return
            # Try sending it to the database
            failure_reason, earliestNextScheduleDt = self.__send(batch)
            self._last_request_failed = failure_reason is not None
            # Reschedule failed sends to a later moment
            if earliestNextScheduleDt is not None:
                self._earliestNextScheduleDt = earliestNextScheduleDt
                self.__rescheduleAll()
            if failure_reason is not None:
                if len(batch) > 1:
                    self.__send_one_by_one(failure_reason, batch)
                else:
                    self.__reschedule(failure_reason, batch[0])
            # Make sure the heap doesn't become too big
            self.__lazy_limit_heap_size()
            # Create snapshots if required
            if time() > self._next_snapshot_moment:
                self.__take_snapshot()
                self._next_snapshot_moment = time() + self._snapshot_period_s
            # Signal if there are no more pending messages
            with self._lock:
                if (len(self._pending_messages) + len(self._new_messages)) == 0:
                    self._no_messages_left.set()
            
            
    def __send(self, batch:"list[TelemessageWrapper]") -> "tuple[str|None, datetime|None]":
        """
        Send the Telemessages of a batch to the database in one request. All messages of a batch have the same
        parameters and headers (see __take_mergeable), so the request uses those of the first one.
        If the sending fails and must be tried again, then the reason is returned, with the earliest next schedule time
        when every message has to wait for it. Otherwise None, None is returned.
        A single message is only tried again after a retry status code, a timeout or a connection error, and dropped
        after any other failure. A merged request is tried again after any failure, see __send_one_by_one.
        """
        tmw = batch[0]
        try:
            headers: "dict[str, str]" = (
                {"Authorization": self.authorizationHeaderFunction()}
                if self.authorizationHeaderFunction is not None
                else {}
            )
            resp = self.session.post(
                self.url,
                params={**self.params, **tmw.telemessage.parameters},
                data=tmw.telemessage.data if len(batch) == 1 else self.__merged_data(batch),
                headers={**headers, **tmw.telemessage.headers},
                timeout=self.timeoutS,
            )
            if 200 <= resp.status_code < 300:
                return None, None
            reason = (
                f"response with status code {resp.status_code} "
                + f"({HTTPStatus(resp.status_code).phrase}): {resp.text}"
            )
            # One message can be the cause of a 500 for a merged request. Then its messages are sent one by one at once:
            # the bad one makes all messages wait when it fails on its own, and waiting here too would make them wait
            # twice. It is the server when the previous request failed too, or when the server says how long to wait.
            can_be_one_message = (
                len(batch) > 1
                and resp.status_code == HTTPStatus.INTERNAL_SERVER_ERROR
                and "retry-after" not in resp.headers
                and not self._last_request_failed
            )
            if resp.status_code in self.retryStatusCodes and not can_be_one_message:
                return reason, self.__getEarliestNextScheduleDt(resp=resp)
            if len(batch) > 1:
                return reason, None
            logging.error(
                " ".join(
                    [
                        f"Dropping telemessage {tmw.subId} due to",
                        f"{reason}.",
                        f"Request telemessage data: {tmw.telemessage.data}",
                    ]
                )
            )
            return None, None
        except requests.Timeout:
            return "timeout", self.__getEarliestNextScheduleDt()
        except requests.ConnectionError:
            return "connection error", self.__getEarliestNextScheduleDt()
        except Exception as e:  # pylint: disable=broad-exception-caught
            if len(batch) > 1:
                return f"unexpected exception {e!r}", None
            logging.exception(f"Dropping telemessage {tmw.subId} due to unexpected exception")
            return None, None


    @staticmethod
    def __merged_data(batch:"list[TelemessageWrapper]") -> bytes:
        """
        Join the data of the telemessages of a batch with newlines. No newline is added after data that already
        ends with one, and empty data adds nothing. __take_mergeable counts the bytes the same way.
        """
        parts: "list[bytes]" = []
        needs_separator = False
        for tmw in batch:
            data = tmw.telemessage.data
            if len(data) == 0:
                continue
            if needs_separator:
                parts.append(b"\n")
            parts.append(data)
            needs_separator = not data.endswith(b"\n")
        return b"".join(parts)


    def __getEarliestNextScheduleDt(self, resp: Optional["requests.Response"] = None) -> datetime:
        """
        Get the earlist time that a new message may be sent. This is based on the "retry-after" header of
        a server response, or 60 seconds plus some jitter time.
        """
        if resp is not None and "retry-after" in resp.headers:
            retryAfterStr = resp.headers["retry-after"]
            try:
                retryAfterFloat = float(retryAfterStr)
                if not math.isfinite(retryAfterFloat):
                    raise ValueError(f"Invalid 'retry-after' header: {retryAfterStr}")
            except ValueError as ex:
                logging.warning(
                    f"Invalid 'retry-after' header will be ignored: {retryAfterStr}"
                )
                # Introduce some jitter to avoid crushing the server
                retryAfterFloat = 60.0 + random.random()*20.0
        else:
            # Introduce some jitter to avoid crushing the server
            retryAfterFloat = 60.0 + random.random()*20.0
        return datetime.now(timezone.utc) + timedelta(seconds=retryAfterFloat)
            
            
    def __get_next(self) -> "list[TelemessageWrapper]|None":
        """
        Get the next TelemessageWrapper to send to the database, together with the waiting ones that can be sent in
        the same request (see __take_mergeable).
        This function blocks until a) a new message arrives or b) the schedule time of the first pending message happens.
        We assume that new messages are scheduled to be sent immediately (should be the case!), so they'll always bubble
        to the top of the heap immediately.
        
        This function returns the batch of TelemessageWrappers to be sent next, except when a stop signal is received.
        In that case it returns None.
        """
        if len(self._pending_messages) == 0:
            # If there are no more messages pending, then wait until new messages arrive
            wait_timeout_s = None
        else:
            # Else wait at most until the next pending message is scheduled to be send
            wait_timeout_s = max(0.0, (self._pending_messages[0]._scheduledDt - datetime.now(timezone.utc)).total_seconds())
        while True:
            
            if not self._stop_signal.is_set():
                # Wait until new messages arive or until the timeout has exceeded
                # - but only if there is no stop event
                self._has_new_messages_or_stop.wait(wait_timeout_s)
                
            # Put all new messages (if any) on the heap
            with self._lock:
                for tmw in self._new_messages:
                    # Make sure that new messages are never scheduled earlier than allowed
                    tmw._scheduledDt = max(tmw._scheduledDt, self._earliestNextScheduleDt)
                    heappush(self._pending_messages, tmw)
                self._new_messages = []
                self._has_new_messages_or_stop.clear()
                
            # If a stop event is set:
            if self._stop_signal.is_set():
                if self._snapshot_folder is None:
                    # In case of a stop event when there is no snapshot folder, try writing each pending message exactly once.
                    # The schedule is ignored here, so every pending message that can be merged goes in the same request.
                    # When that request fails, each of its messages is still tried once on its own.
                    if len(self._pending_messages) == 0:
                        return None
                    batch = self.__take_mergeable(heappop(self._pending_messages), onlyDue=False)
                    for tmw in batch:
                        tmw._retryNr = self.maximumRetries      # This forces that there will only be one try, no reschedule.
                    return batch
                else:
                    # Else returning None signals to snapshot all pending messages
                    return None
            elif len(self._pending_messages) > 0:
                if self._pending_messages[0]._scheduledDt > datetime.now(timezone.utc):
                    # Wait if the next pending message is scheduled to be send in the future
                    wait_timeout_s = max(0.0, (self._pending_messages[0]._scheduledDt - datetime.now(timezone.utc)).total_seconds())
                    continue
                else:
                    # if not self._stop.is_set(), then there should always be pending messages - but better safe than sorry so check!
                    # Get the message that is scheduled to be send first
                    return self.__take_mergeable(heappop(self._pending_messages), onlyDue=True)
            else:
                # There are no pending messages, so wait until new messages arrive
                wait_timeout_s = None
    
    
    @staticmethod
    def __is_mergeable(telemessage:Telemessage) -> bool:
        """Whether the data of a telemessage may be joined with that of others: compressed bodies cannot be."""
        if not isinstance(telemessage.data, (bytes, bytearray)) or not isinstance(telemessage.headers, dict):
            return False
        return not any(str(key).lower() == "content-encoding" for key in telemessage.headers)


    def __take_mergeable(self, first:TelemessageWrapper, onlyDue:bool) -> "list[TelemessageWrapper]":
        """
        Return a batch for one request: the given TelemessageWrapper (already taken from the heap), followed by the
        waiting ones that can be sent with it, taken from the heap in the order they are scheduled. A waiting message
        joins when it has the same parameters and the same headers as the first one, it is due (unless onlyDue is False)
        and the joined data stay within maxMergedBytes. Messages with a Content-Encoding header, and messages of a
        request that failed, never join.
        Nothing waits for more messages: when no other message is waiting, the batch is just the given one.

        Waiting messages for other parameters (another destination) are skipped and stay on the heap. The scan stops
        at the first waiting message with the same parameters that cannot join, so that a message never goes out before
        one for the same destination that is scheduled earlier.
        """
        batch = [first]
        maxBytes = self._max_merged_bytes
        telemessage = first.telemessage
        if maxBytes is None or first._sendAlone or not self.__is_mergeable(telemessage):
            return batch
        nrBytes = len(telemessage.data)
        if nrBytes >= maxBytes:
            return batch
        # Count the bytes as __merged_data joins them
        needs_separator = nrBytes > 0 and not telemessage.data.endswith(b"\n")
        now = datetime.now(timezone.utc)
        skipped: "list[TelemessageWrapper]" = []
        while len(self._pending_messages) > 0:
            candidate = self._pending_messages[0]
            if onlyDue and candidate._scheduledDt > now:
                # The heap gives the messages in the order they are scheduled: no later one is due either
                break
            candidateMessage = candidate.telemessage
            if candidateMessage.parameters != telemessage.parameters:
                skipped.append(heappop(self._pending_messages))
                continue
            if (
                candidate._sendAlone
                or candidateMessage.headers != telemessage.headers
                or not isinstance(candidateMessage.data, (bytes, bytearray))
            ):
                break
            data = candidateMessage.data
            addedBytes = len(data) + (1 if needs_separator and len(data) > 0 else 0)
            if nrBytes + addedBytes > maxBytes:
                break
            batch.append(heappop(self._pending_messages))
            nrBytes += addedBytes
            if len(data) > 0:
                needs_separator = not data.endswith(b"\n")
        for tmw in skipped:
            heappush(self._pending_messages, tmw)
        return batch

    
    def __rescheduleAll(self):
        """Make sure no pending messages are scheduled to be send before the earliest next schedule time."""
        for tmw in self._pending_messages:
            tmw._scheduledDt = max(tmw._scheduledDt, self._earliestNextScheduleDt)
        if self._max_merged_bytes is not None:
            # Messages that are scheduled at the same moment now may be in the wrong order: see _failedAlone
            heapify(self._pending_messages)
    
    
    def __reschedule(self, reason:str, tmw:TelemessageWrapper):
        """Reschedule sending the telemessage to a later moment - if possible - otherwise it is dropped. """
        if tmw._retryNr + 1 <= self.maximumRetries:
            logging.warning(f"Retrying request for tmw {tmw.subId} after {reason}")
            tmw._scheduledDt = max(
                datetime.now(timezone.utc) + timedelta(
                    seconds=min(
                        self.initialRetryDelayS * 2**tmw._retryNr,
                        self.maximumRetryDelayS,
                    )
                ),
                self._earliestNextScheduleDt,
            )
            tmw._retryNr += 1
            if self._max_merged_bytes is not None:
                tmw._sendAlone = tmw._failedAlone = True
            heappush(self._pending_messages, tmw)
        else:
            logging.error(
                " ".join(
                    [
                        "Maximum number of retries exceeded,",
                        f"dropping telemessage due to {reason}",
                    ]
                )
            )
            
            
    def __send_one_by_one(self, reason:str, batch:"list[TelemessageWrapper]"):
        """
        Put the telemessages of a failed merged request back on the heap, to be sent one by one from now on.
        The failure says nothing about the single messages. A server that is down fails every request, and one bad
        message can make a server reject all of them: InfluxDB 1.x stores nothing ("field type conflict") when a
        request writes two types to a field that is new in the shard. So the failure does not count as a try of any
        message: each of them keeps all its retries, and only the bad message can be dropped.
        """
        logging.warning(f"Sending the {len(batch)} telemessages of a merged request one by one after {reason}")
        for tmw in batch:
            tmw._sendAlone = True
            tmw._scheduledDt = max(tmw._scheduledDt, self._earliestNextScheduleDt)
            heappush(self._pending_messages, tmw)
            
            
    def __lazy_limit_heap_size(self):
        """ Limit the amount of messages that still has to be send. """
        # We know from the docs of heapq that:
        # "Heaps are arrays for which a[k] <= a[2*k+1] and a[k] <= a[2*k+2] for all k, counting elements from 0"
        # There is no guarantee that this is perfectly sorted from early to late in our case, but at least messages
        # at the end of the queue will tend to be later. Our lazy approach to limit the size of the heap is to drop
        # messages that are at the end of the heap. This is fast and easy.
        if self._max_heap_size is None or len(self._pending_messages) <= self._max_heap_size:
            return
        if self._max_merged_bytes is not None:
            # Merging puts the messages for other destinations back at the end, where they would be dropped first.
            # So sort first: a sorted list is a heap too, with the newest messages at the end. Not by subId: messages
            # from a snapshot still have the subId of an earlier process.
            self._pending_messages.sort(key=lambda tmw: (tmw._scheduledDt, tmw._failedAlone, tmw.creationDt))
        while len(self._pending_messages) > self._max_heap_size:
            self._pending_messages.pop()
            
            
    def __take_snapshot(self):
        """
        Take a snapshot of all the telemessages that are currently loaded in memory, so that they are preserved
        in case the application restarts. Only telemessages that are sufficiently old are snapshotted.
        If a telemessage doesn't exist any more in memory (either it has been written to the database or it has been discarted),
        then its snapshot is also removed.
        """
        if self._snapshot_folder is None:
            return
        
        # Make sure the snapshot folder exists
        try:
            os.makedirs(self._snapshot_folder, exist_ok=True)
        except Exception as e:
            logging.error(f"Failed creating snapshot folder {self._snapshot_folder}! Not taking snapshots")
            return
        
        # Check which snapshots exist
        existing_snapshot_filenames = set(os.listdir(self._snapshot_folder))
        used_snapshot_filenames = set()
        
        # Write all telemessages to the snapshot folder if they haven't been written yet.
        dt_limit = datetime.now(timezone.utc) - timedelta(seconds=self._min_snapshot_age_s)
        
        for tmw in self._pending_messages:
            if tmw.creationDt > dt_limit:
                continue
            filename = f"{tmw.creationDt.strftime('%Y%m%dT%H%M%S%f')}_subId_{tmw.subId}.pickle"
            used_snapshot_filenames.add(filename)
            # Don't snapshot messages that are already snapshotted
            if filename in existing_snapshot_filenames:
                continue
            snapshotPath = os.path.join(self._snapshot_folder, filename)
            try:
                with open(snapshotPath, "wb") as file:
                    pickle.dump(tmw.telemessage, file)
                logging.info(f"Saved Telemessage to '{snapshotPath}'")
            except Exception as e:
                logging.error(f"Error while saving Telemessage to '{snapshotPath}'!"
                              f"Exception: {e}")
            except:
                logging.error(f"Error while saving Telemessage to '{snapshotPath}'!"
                              "Check file permissions and the existence of the snapshot folder.")
            
        # Remove all telemessages from the snapshot folder that are no longer in memory.
        obsolete_snapshot_filenames = existing_snapshot_filenames.difference(used_snapshot_filenames)
        for filename in obsolete_snapshot_filenames:
            snapshotPath = os.path.join(self._snapshot_folder, filename)
            try:
                os.remove(snapshotPath)
            except Exception as e:
                logging.error(f"Error while removing snapshot {snapshotPath}. Exception: {e}")
            except:
                logging.error(f"Unknown error while removing snapshot {snapshotPath}.")
                