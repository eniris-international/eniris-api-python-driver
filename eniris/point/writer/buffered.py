import logging
import time
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from threading import RLock, Thread, Condition
from typing import Optional, Union, Tuple, FrozenSet

from eniris.point import Point, Namespace, FieldSet
from eniris.point.point import _escapeName
from eniris.point.writer.writer import PointToTelemessageWriter
from eniris.telemessage import Telemessage
from eniris.telemessage.writer import TelemessageWriter

# Constant to convert timestamps to nanoseconds
NANOSECOND_CONVERSION = 10**9

PointKey = Tuple[str, int, FrozenSet[Tuple[str, str]]]


def createPointKey(point: Point) -> PointKey:
    """Create a unique key for the given Point.

    Args:
        point (Point): Point for which to create the key.

    Returns:
        PointKey: A tuple containing the measurement, timestamp in nanoseconds,\
          and a frozenset of the tag key-value pairs.
    """
    return (
        point.measurement,
        int(point.time.timestamp() * NANOSECOND_CONVERSION),
        frozenset(point.tags.items()),
    )


@dataclass
class PointBuffer:
    """A buffer containing points sharing a single namespace, allowing points to be
    appended and converted to Telemessages. The buffer keeps track of the total number
    of bytes of its contents when represented  in line protocol (including newline
    characters). Each PointBuffer also stores its creation datetime, and its creation
    time on the monotonic clock (creationMonotonicS). The writers measure the age of a
    buffer on the monotonic clock, so that a step of the wall clock (an NTP correction,
    a manual change) neither holds its points back nor releases them early.

    This class is not internally thread-safe.
    """

    namespace: Namespace
    creationDt: datetime
    creationMonotonicS: float
    pointMap: "dict[PointKey, dict[str, Union[bool,float,int,str]]]"
    nrBytes: int

    def __init__(self, namespace: Namespace):
        self.namespace = namespace
        self.creationDt = datetime.now(timezone.utc)
        self.creationMonotonicS = time.monotonic()
        self.pointMap = {}
        self.nrBytes = 0

    def calculateNrExtraBytes(
        self, point: Point, pointKey: Optional[PointKey] = None
    ) -> int:
        """Calculate the change in the number of bytes of the buffer line protocol
        representation when a given Point would be added.

        Args:
        - point (Point): The point to evaluate.
        - pointKey (PointKey, optional): createPointKey(point), when the caller has
          it already. Computed when omitted.

        Returns:
        - int: The change in the number of bytes
        """
        if pointKey is None:
            pointKey = createPointKey(point)
        escapeValue = FieldSet.escapeValue
        existingFields = self.pointMap.get(pointKey)
        if existingFields is None:
            # A new line: the measurement, a comma and the tags, a space and the time,
            # and the newline
            nrExtraBytes = (
                len(Point.escapeMeasurement(point.measurement))
                + (1 + len(point.tags.toLineProtocol()) if len(point.tags) > 0 else 0)
                + (1 + len(str(pointKey[1])) if point.time is not None else 0)
                + 1
            )
            # Each field: its key, "=", its value and the character before it (the
            # space before the first field, a comma before the others)
            for fieldKey, value in point.fields.items():
                nrExtraBytes += 2 + len(_escapeName(fieldKey)) + len(escapeValue(value))
            return nrExtraBytes
        nrExtraBytes = 0
        for fieldKey, value in point.fields.items():
            if fieldKey in existingFields:
                nrExtraBytes += len(escapeValue(value)) - len(
                    escapeValue(existingFields[fieldKey])
                )
            else:
                nrExtraBytes += 2 + len(_escapeName(fieldKey)) + len(escapeValue(value))
        return nrExtraBytes

    def append(
        self,
        point: Point,
        nrExtraBytes: Optional[int] = None,
        pointKey: Optional[PointKey] = None,
    ):
        """Append a point to the buffer. If a point with similar attributes exists,
        it will be updated.

        Args:
        - point (Point): The point to be appended.
        - nrExtraBytes (int, optional): calculateNrExtraBytes(point), when the caller
          has it already. It must have been calculated on this buffer as it is now.
          Computed when omitted.
        - pointKey (PointKey, optional): createPointKey(point), when the caller has it
          already. Computed when omitted.
        """
        if pointKey is None:
            pointKey = createPointKey(point)
        if nrExtraBytes is None:
            nrExtraBytes = self.calculateNrExtraBytes(point, pointKey)
        self.nrBytes += nrExtraBytes
        existingFields = self.pointMap.get(pointKey)
        if existingFields is None:
            self.pointMap[pointKey] = dict(point.fields.items())
        else:
            existingFields.update(point.fields.items())

    def toPoints(self):
        """Convert the stored points in the buffer back to a list of Point objects.

        Returns:
        - list[Point]: A list of Point objects reconstructed from the buffer's contents.
        """
        return [
            Point(
                self.namespace,
                measurement,
                datetime.fromtimestamp(time / NANOSECOND_CONVERSION, tz=timezone.utc),
                {el[0]: el[1] for el in tagSet},
                self.pointMap[(measurement, time, tagSet)],
            )
            for (measurement, time, tagSet) in self.pointMap
        ]

    def toTelemessage(self):
        """Convert the stored points in the buffer into a Telemessage object.

        Returns:
        - Telemessage: A Telemessage representation of the points in the buffer.
        """
        # The lines are made straight from the buffer: the same lines as
        # toLineProtocol() of the points toPoints() would rebuild, without building and
        # validating those points again (every pair in the buffer was validated when
        # its point was made)
        escapeMeasurement = Point.escapeMeasurement
        escapeValue = FieldSet.escapeValue
        lines = []
        for (measurement, timeNs, tagSet), fields in self.pointMap.items():
            tags = [f"{_escapeName(key)}={_escapeName(value)}" for key, value in tagSet]
            tags.sort()
            # The time goes through a datetime, as in toPoints(), so that it is rounded
            # exactly as before
            timestamp = datetime.fromtimestamp(
                timeNs / NANOSECOND_CONVERSION, tz=timezone.utc
            ).timestamp()
            line = (
                escapeMeasurement(measurement)
                + ("," + ",".join(tags) if tags else "")
                + " "
                + ",".join(
                    [f"{_escapeName(key)}={escapeValue(value)}" for key, value in fields.items()]
                )
                + " "
                + str(int(timestamp * 1_000_000_000))
            )
            lines.append(line.encode("utf-8"))
        return Telemessage(self.namespace.toUrlParameters(), lines)


class PointBufferDict:
    """A PointBufferDict manages a dictionary of PointBuffer instances,
    indexed by namespace. It ensures that each buffer stays within a defined size
    and handles flushing buffers to Telemessages.

    Args:
      maximumBatchSizeBytes (int, optional): Maximum size in bytes for internal\
        PointBuffer (i.e. each set of points sharing the same namespace).\
        Defaults to 10 MB
      maximumBufferSizeBytes (int, optional): Maximum size in bytes all buffers in the\
        entire dictionary combined. Defaults to 100 MB

    This class is thread-safe.
    """

    def __init__(
        self,
        maximumBatchSizeBytes: int = 10_000_000,
        maximumBufferSizeBytes: int = 100_000_000,
    ):
        self.maximumBatchSizeBytes = maximumBatchSizeBytes
        self.maximumBufferSizeBytes = maximumBufferSizeBytes
        self._lock = RLock()
        self._namespace2buffer: "dict[frozenset[tuple[str, str]], PointBuffer]" = {}
        self._nrBytes = 0
        self._isStopping = False
        self._newContentOrStoppingCondition: Condition = Condition(self._lock)
        self._stoppingCondition: Condition = Condition(self._lock)

    def writePoints(self, points: "list[Point]"):
        """Writes a list of points to the buffer dictionary. If any buffer becomes too
        large, it will be flushed and a Telemessage object will be created.

        Args:
        - points (list[Point]): A list of points to write to the buffer.

        Returns:
        - list[Telemessage]: A list of Telemessage objects created from flushed buffers.
        """
        messages: "list[Telemessage]" = []
        if len(points) == 0:
            return messages
        with self._lock:
            # Add all points to namespace2buffer
            for point in points:
                namespaceKey = frozenset(point.namespace.toUrlParameters().items())
                buffer = self._namespace2buffer.get(namespaceKey)
                if buffer is None:
                    buffer = PointBuffer(point.namespace)
                    self._namespace2buffer[namespaceKey] = buffer
                # The key and the size of the point are worked out once, and handed to
                # append
                pointKey = createPointKey(point)
                nrExtraBytes = buffer.calculateNrExtraBytes(point, pointKey)
                if (
                    buffer.nrBytes > 0
                    and buffer.nrBytes + nrExtraBytes > self.maximumBatchSizeBytes
                ):
                    messages.append(buffer.toTelemessage())
                    self._nrBytes -= buffer.nrBytes
                    buffer = PointBuffer(point.namespace)
                    self._namespace2buffer[namespaceKey] = buffer
                    nrExtraBytes = buffer.calculateNrExtraBytes(point, pointKey)
                # To keep self._nrBytes consistent, we remove the buffer's byte size,
                # add an element to the buffer, and then add the new buffer bytesize
                self._nrBytes -= buffer.nrBytes
                buffer.append(point, nrExtraBytes, pointKey)
                self._nrBytes += buffer.nrBytes
            # Check whether an immediate flush is required
            if self._nrBytes > self.maximumBufferSizeBytes:
                messages += self.flush()
            else:
                self._newContentOrStoppingCondition.notify()
        return messages

    def flush(self) -> "list[Telemessage]":
        """Flushes buffers from the dictionary, creating Telemessage objects
        for each set of points sharing the same namespace.
        This method will empty the buffer.

        Returns:
        - list[Telemessage]: A list of Telemessage objects created from the
          flushed buffers.
        """
        messages: "list[Telemessage]" = []
        with self._lock:
            for buffer in self._namespace2buffer.values():
                messages.append(buffer.toTelemessage())
            self._namespace2buffer = {}
            self._nrBytes = 0
        return messages

    def stop(self):
        with self._lock:
            self._isStopping = True
            self._newContentOrStoppingCondition.notify()
            self._stoppingCondition.notify()


class BufferedPointToTelemessageWriter(PointToTelemessageWriter):
    """A PointWriter which outputs Telemessages asynchroneously.
    It combines messages sharing the same namespace in a buffer, outputting them in a
    single Telemessage, thus ensuring that Telemessages are written efficiently.
    The maximum size of individual buffers, the combined size of all buffers and the
    maximum time a point can be hold in a buffer before being written can be configured.
    This class is useful when one or more threads generate a large numer of small
    batches of Points.

    Args:
      lingerTimeS (float or None, optional): Maximum time a point can be hold in a buffer\
        before being written, measured on the monotonic clock. When set to None, the\
        buffer is never flushed. Defaults to 1 s
      maximumBatchSizeBytes (int, optional): Maximum size in bytes for each PointBuffer\
        batch. Defaults to 10 MB
      maximumBufferSizeBytes (int, optional): Maximum size in bytes for the entire\
        buffer. Defaults to 100 MB

    Example:
      >>> from eniris.point import Point
      >>> from eniris.point.writer import BufferedPointToTelemessageWriter
      >>> from eniris.telemessage.writer import TelemessagePrinter
      >>> from datetime import datetime
      >>> import time
      >>>
      >>> ns = {'database': 'myDatabase', 'retentionPolicy': 'myRetentionPolicy'}
      >>> pLiving0 = Point(ns, 'homeSensors', datetime(2023, 1, 1), {'id': 'livingroomSensor'}, {'temp_C': 18., 'humidity_perc': 20.})
      >>> pSauna0 = Point(ns, 'homeSensors', datetime(2023, 1, 1), {'id': 'saunaSensor'}, {'temp_C': 40., 'humidity_perc': 90.})
      >>>
      >>> writer = BufferedPointToTelemessageWriter(TelemessagePrinter(), lingerTimeS=0.1)
      >>> writer.writePoints([pLiving0])
      >>> time.sleep(0.01)
      >>> writer.writePoints([pSauna0])
      >>> time.sleep(0.1)
      TelemessagePrinter Telemessage(parameters={'db': 'myDatabase', 'rp': 'myRetentionPolicy'}, data=[b'homeSensors,id=livingroomSensor temp_C=18.0,humidity_perc=20.0 1672527600000000000', b'homeSensors,id=saunaSensor temp_C=40.0,humidity_perc=90.0 1672527600000000000'])
    """

    def __init__(
        self,
        output: TelemessageWriter,
        lingerTimeS: "float|None" = 1,
        maximumBatchSizeBytes: int = 10_000_000,
        maximumBufferSizeBytes: int = 100_000_000,
    ):
        self.closed = False
        super().__init__(output)
        self.pointBufferDict = PointBufferDict(
            maximumBatchSizeBytes, maximumBufferSizeBytes
        )
        self.daemon: "Optional[BufferedPointToTelemessageWriterDaemon]"
        if lingerTimeS is not None:
            self.daemon = BufferedPointToTelemessageWriterDaemon(
                output, self.pointBufferDict, lingerTimeS
            )
            self.daemon.start()
        else:
            self.daemon = None

    def writePoints(self, points: "list[Point]"):
        """Write each Point of a list to its the buffer corresponding with its
        namespace. If a specific buffer becomes too large or if the combined size of
        all buffers becomed too large, it will be emptied and a Telemessage will be
        sent via the output.

        Args:
        - points (list[Point]): A list of points to write to the buffer.
        """
        self._writeMessages(self.pointBufferDict.writePoints(points))

    def _flush(self):
        """Flushes all points from the namespace buffers, writing them to the output
        as Telemessages."""
        self._writeMessages(self.pointBufferDict.flush())

    def _writeMessages(self, messages: "list[Telemessage]"):
        """Write each Telemessage of a list to the output.
        When a daemon is present, messages from the deamon cannot bubble up
        and thus we catch exceptions which occur when writing from the main
        thread for consistency. When no daemon is present, exceptions are allowed
        to bubble up.

        Args:
        - messages (list[Telemessage]): A list of messages to write to the output.
        """
        for message in messages:
            if self.daemon:
                try:
                    # TODO: This is not thread safe. We shoud probably do "with self.pointBufferDict._lock:""
                    self.output.writeTelemessage(message)
                except Exception:  # pylint: disable=broad-exception-caught
                    logging.exception(
                        "Failed to write Telemessage from "
                        + "BufferedPointToTelemessageWriter"
                    )
            else:
                self.output.writeTelemessage(message)
                
    def close(self):
        """Destructor method for the BufferedPointToTelemessageWriter. Stops the
        daemon and flushes any remaining messages."""
        if not self.closed:
            self.closed = True
            self.flush()
            self.pointBufferDict.stop()
            if self.daemon:
                self.daemon.join()
            self.output.close()

    def __del__(self):
        self.close()


class BufferedPointToTelemessageWriterDaemon(Thread):
    """Daemon thread for BufferedPointToTelemessageWriter, to ensure that points are
    outputted automatically when they are stored in a buffer for a specific duration.

    This daemon ensures that buffered points are written as Telemessages even if they
    don't fill a complete buffer by checking whether the buffer holding the point is
    older than a configured duration.

    Args:
      lingerTimeS (float, optional): Maximum time a point can be hold in a buffer\
        before being written, measured on the monotonic clock. Defaults to 1 s
    """

    # pylint: disable=protected-access

    def __init__(
        self,
        output: TelemessageWriter,
        pointBufferDict: PointBufferDict,
        lingerTimeS: float = 1,
    ):
        super().__init__()
        self.output = output
        self.lingerTimeS = lingerTimeS
        self.pointBufferDict = pointBufferDict
        self.daemon = True
        self.name = "buffered-point-to-telemsg-writer-daemon"

    def run(self) -> None:
        logging.debug("Started BufferedPointToTelemessageWriterDaemon")
        with self.pointBufferDict._lock:
            while True:
                while (
                    not self.pointBufferDict._isStopping
                    and len(self.pointBufferDict._namespace2buffer) == 0
                ):
                    self.pointBufferDict._newContentOrStoppingCondition.wait()
                if self.pointBufferDict._isStopping:
                    logging.debug("Stopped BufferedPointToTelemessageWriterDaemon")
                    return
                # Empty the buffers with old content. Their age is measured on the
                # monotonic clock (see PointBuffer)
                thresholdS = time.monotonic() - self.lingerTimeS
                newNamespace2buffer = {}
                for key in self.pointBufferDict._namespace2buffer:
                    buffer = self.pointBufferDict._namespace2buffer[key]
                    if buffer.creationMonotonicS <= thresholdS:
                        try:
                            self.output.writeTelemessage(buffer.toTelemessage())
                        except Exception:  # pylint: disable=broad-exception-caught
                            logging.exception(
                                "Failed to write Telemessage from "
                                "BufferedPointToTelemessageWriterDaemon.run"
                            )
                        self.pointBufferDict._nrBytes -= buffer.nrBytes
                    else:
                        newNamespace2buffer[key] = buffer
                self.pointBufferDict._namespace2buffer = newNamespace2buffer
                # Check which buffer needs to be emptied next and sleep for an appropriate amount of time
                minCreationS: "float|None" = None
                for buffer in self.pointBufferDict._namespace2buffer.values():
                    if minCreationS is None or buffer.creationMonotonicS < minCreationS:
                        minCreationS = buffer.creationMonotonicS
                if minCreationS is not None:
                    sleepTimeS = minCreationS + self.lingerTimeS - time.monotonic()
                    if sleepTimeS > 0:
                        self.pointBufferDict._stoppingCondition.wait(sleepTimeS)



class NaiveBufferedPointToTelemessageWriter(PointToTelemessageWriter):
    """
    A NaiveBufferedPointToTelemessageWriter is similar to a BufferedPointToTelemessageWriter,
    with the distinction that it does not guarantee that a buffer will be flushed
    immediately when the lingerTimeS has passed since its creation. Buffers will
    only be flushed if writePoints() is called, and they are expired at that moment,
    or too big in size.
    
    This is useful in cases where we want to avoid having a worker thread, and
    we are sure Points are produced regularly, and we want to ensure that points
    are written as efficiently as possible, and we don't care about the exact timing.

    Args:
      output (TelemessageWriter): The output TelemessageWriter to write to
      lingerTimeS (float, optional): Minimum time a point should be hold in a buffer\
        before being written, measured on the monotonic clock. When set to zero, points\
        are passed through immediately.
        Defaults to 1 s
      maximumBatchSizeBytes (int, optional): Maximum size in bytes for each PointBuffer\
        batch. Defaults to 10 MB
      maximumBufferSizeBytes (int, optional): Maximum size in bytes for the entire\
        buffer. Defaults to 100 MB

    Example:
      >>> from eniris.point import Point
      >>> from eniris.point.writer import NaiveBufferedPointToTelemessageWriter
      >>> from eniris.telemessage.writer import TelemessagePrinter
      >>> from datetime import datetime
      >>> import time
      >>>
      >>> ns = {'database': 'myDatabase', 'retentionPolicy': 'myRetentionPolicy'}
      >>> pLiving0 = Point(ns, 'homeSensors', datetime(2023, 1, 1), {'id': 'livingroomSensor'}, {'temp_C': 18., 'humidity_perc': 20.})
      >>> pSauna0 = Point(ns, 'homeSensors', datetime(2023, 1, 1), {'id': 'saunaSensor'}, {'temp_C': 40., 'humidity_perc': 90.})
      >>>
      >>> writer = NaiveBufferedPointToTelemessageWriter(TelemessagePrinter(), lingerTimeS=0.1)
      >>> writer.writePoints([pLiving0])
      >>> time.sleep(0.01)
      >>> writer.writePoints([pSauna0])
      >>> time.sleep(0.1)
      TelemessagePrinter Telemessage(parameters={'db': 'myDatabase', 'rp': 'myRetentionPolicy'}, data=[b'homeSensors,id=livingroomSensor temp_C=18.0,humidity_perc=20.0 1672527600000000000', b'homeSensors,id=saunaSensor temp_C=40.0,humidity_perc=90.0 1672527600000000000'])
    """

    def __init__(
        self,
        output: TelemessageWriter,
        lingerTimeS: float = 1.0,
        maximumBatchSizeBytes: int = 10_000_000,
        maximumBufferSizeBytes: int = 100_000_000,
    ):
        super().__init__(output)
        self.pointBufferDict = PointBufferDict(
            maximumBatchSizeBytes, maximumBufferSizeBytes
        )
        self.lingerTime = timedelta(seconds=lingerTimeS)
        self.closed = False

    def writePoints(self, points: "list[Point]"):
        """Write each Point of a list to its the buffer corresponding with its
        namespace. If a specific buffer becomes too large or if the combined size of
        all buffers becomed too large, it will be emptied and a Telemessage will be
        sent via the output.

        Args:
        - points (list[Point]): A list of points to write to the buffer.
        """
        if self.closed:
            # Drop points if the writer is closed already!
            return
        # Add points to the buffers. If they would become too large,
        # telemessages are created
        messages = self.pointBufferDict.writePoints(points)
        # Empty the buffers with old content, measured on the monotonic clock (see
        # PointBuffer)
        thresholdS = time.monotonic() - self.lingerTime.total_seconds()
        newNamespace2buffer = {}
        with self.pointBufferDict._lock:
            for key, buffer in self.pointBufferDict._namespace2buffer.items():
                if buffer.creationMonotonicS <= thresholdS:
                    messages.append(buffer.toTelemessage())
                    self.pointBufferDict._nrBytes -= buffer.nrBytes
                else:
                    newNamespace2buffer[key] = buffer
            self.pointBufferDict._namespace2buffer = newNamespace2buffer
        # Write the messages
        self._writeMessages(messages)

    def _flush(self):
        """Flushes all points from the namespace buffers, writing them to the output
        as Telemessages."""
        self._writeMessages(self.pointBufferDict.flush())

    def _writeMessages(self, messages: "list[Telemessage]"):
        """Write each Telemessage of a list to the output.
        When a daemon is present, messages from the deamon cannot bubble up
        and thus we catch exceptions which occur when writing from the main
        thread for consistency. When no daemon is present, exceptions are allowed
        to bubble up.

        Args:
        - messages (list[Telemessage]): A list of messages to write to the output.
        """
        for message in messages:
            self.output.writeTelemessage(message)
                
    def close(self):
        """Destructor method for the BufferedPointToTelemessageWriter. Stops the
        daemon and flushes any remaining messages."""
        if not self.closed:
            self.flush()
            self.pointBufferDict.stop()
            self.closed = True
            self.output.close()

    def __del__(self):
        self.close()

