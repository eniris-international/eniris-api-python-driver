"""Tests of the cheap paths for the common types: the validation of tag and field sets,
the escapes, and the buffer of the buffered writers, which makes its lines without
rebuilding the points.

Run them from the root of the repository: python -m unittest discover -s tests
"""

import unittest
from datetime import datetime, timedelta, timezone

from eniris.point import Point
from eniris.point.namespace import V1Namespace
from eniris.point.point import FieldSet, TagSet
from eniris.point.writer.buffered import PointBuffer, PointBufferDict, createPointKey

NAMESPACE = {"database": "myDatabase", "retentionPolicy": "myRetentionPolicy"}


class Text(str):
    pass


class Number(float):
    pass


class Whole(int):
    pass


def escapeNameAsBefore(name, characters=(",", "=", " ")):
    """The escape of a name as it was: every str.replace, always"""
    name = name.replace("\\", "\\\\")
    for character in characters:
        name = name.replace(character, "\\" + character)
    return name


def escapeFieldValueAsBefore(value):
    """The escape of a field value as it was: the isinstance checks"""
    if isinstance(value, bool):
        return "T" if value else "F"
    if isinstance(value, int):
        return f"{value}i"
    if isinstance(value, float):
        return str(value)
    return '"' + str(value).replace("\\", "\\\\").replace('"', '\\"') + '"'


class TestValidationOfOtherTypes(unittest.TestCase):
    """A dictionary is validated as a whole, by validateKeys and validateValues. An
    invalid pair gives the same error as those two give for its key and its value."""

    def testSameErrorAsTheValidators(self):
        cases = [
            (TagSet, 5, "a"),
            (TagSet, "", "a"),
            (TagSet, "a\nb", "a"),
            (TagSet, "_a", "a"),
            (TagSet, Text("_a"), "a"),
            (TagSet, "id", 3),
            (TagSet, "id", ""),
            (TagSet, "id", "a\nb"),
            (TagSet, "id", Text("")),
            (FieldSet, 5, 1.0),
            (FieldSet, "", 1.0),
            (FieldSet, "_x", 1.0),
            (FieldSet, "x", float("nan")),
            (FieldSet, "x", float("-inf")),
            (FieldSet, "x", Number("nan")),
            (FieldSet, "x", Number("inf")),
            (FieldSet, "x", "a\nb"),
            (FieldSet, "x", Text("a\nb")),
            (FieldSet, "x", None),
            (FieldSet, "x", b"x"),
            (FieldSet, "x", 1j),
        ]
        for cls, key, value in cases:
            with self.subTest(cls=cls.__name__, key=key, value=value):
                with self.assertRaises((TypeError, ValueError)) as direct:
                    cls.validateKeys((key,))
                    cls.validateValues((value,))
                with self.assertRaises(type(direct.exception)) as built:
                    cls({key: value})
                self.assertEqual(str(built.exception), str(direct.exception))

    def testSubclassesOfTheCommonTypesAreKept(self):
        fields = FieldSet({Text("x"): Number(2.5), "i": Whole(3), "s": Text("t")})
        self.assertEqual(fields.toLineProtocol(), 'x=2.5,i=3i,s="t"')
        self.assertEqual(TagSet({Text("k"): Text("v")}).toLineProtocol(), "k=v")

    def testEdgeValuesThatAreValid(self):
        fields = FieldSet({"z": -0.0, "big": 1e308, "tiny": 5e-324, "long": 2**70, "e": ""})
        self.assertEqual(
            fields.toLineProtocol(),
            'z=-0.0,big=1e+308,tiny=5e-324,long=1180591620717411303424i,e=""',
        )


class TestEscapes(unittest.TestCase):
    NAMES = ["plain", "a b", "a,b", "a=b", "a\\b", "end\\", "\\,= ", "é ü", 'q"t', Text("t x")]

    def testNamesAsBefore(self):
        for name in self.NAMES:
            with self.subTest(name=name):
                self.assertEqual(TagSet.escapeKey(name), escapeNameAsBefore(name))
                self.assertEqual(TagSet.escapeValue(name), escapeNameAsBefore(name))
                self.assertEqual(FieldSet.escapeKey(name), escapeNameAsBefore(name))
                self.assertEqual(
                    Point.escapeMeasurement(name), escapeNameAsBefore(name, (",", " "))
                )

    def testFieldValuesAsBefore(self):
        values = [1.5, -0.0, 1e16, 5e-324, 3, -7, 2**70, True, False, "", "a"]
        values += ['q"u\\o', "back\\slash", 'say "hi"', "a b,c=d", Text('q"'), Number(2.5), Whole(4)]
        for value in values:
            with self.subTest(value=value):
                self.assertEqual(FieldSet.escapeValue(value), escapeFieldValueAsBefore(value))

    def testInvalidFieldValue(self):
        with self.assertRaises(TypeError):
            FieldSet.escapeValue(None)


def makePoints():
    """Points with escapes in every name, three timestamps (one with microseconds, one
    in another time zone), and for every point a second one with the same line key
    that changes one field and adds another"""
    times = [
        datetime(2026, 1, 1, tzinfo=timezone.utc),
        datetime(2026, 1, 1, 0, 0, 0, 123457, tzinfo=timezone.utc),
        datetime(2026, 6, 1, 12, 0, 0, 999999, tzinfo=timezone(timedelta(hours=2))),
    ]
    points = []
    for i, measurement in enumerate(["m", "my measurement,x", "back\\slash"]):
        for j, time in enumerate(times):
            tags = {} if j == 0 else {"id": f"node {i}", "z=key": "a,b"}
            fields = {"f 1": 1.5 * j, "i": j, "b": j == 1, "s": f'say "{measurement}"'}
            points.append(Point(dict(NAMESPACE), measurement, time, tags, fields))
            points.append(
                Point(dict(NAMESPACE), measurement, time, dict(tags), {"i": 10 + j, "new,field": "x"})
            )
    return points


class TestPointBuffer(unittest.TestCase):
    def assertLinesOfTheRebuiltPoints(self, buffer):
        """The telemessage holds the lines of the points toPoints() rebuilds (what it
        held before), and nrBytes is their size, each line with its newline"""
        expected = [point.toLineProtocol().encode("utf-8") for point in buffer.toPoints()]
        self.assertEqual(buffer.toTelemessage().data, b"\n".join(expected))
        self.assertEqual(buffer.nrBytes, sum(len(line) + 1 for line in expected))

    def testLinesAndSize(self):
        buffer = PointBuffer(V1Namespace(**NAMESPACE))
        for point in makePoints():
            buffer.append(point)
            self.assertLinesOfTheRebuiltPoints(buffer)
        self.assertEqual(len(buffer.pointMap), 9)

    def testMergedLine(self):
        buffer = PointBuffer(V1Namespace(**NAMESPACE))
        for point in makePoints()[:2]:
            buffer.append(point)
        self.assertEqual(
            buffer.toTelemessage().data.decode(),
            'm f\\ 1=0.0,i=10i,b=F,s="say \\"m\\"",new\\,field="x" 1767225600000000000',
        )

    def testKeyAndSizeHandedIn(self):
        withArguments = PointBuffer(V1Namespace(**NAMESPACE))
        withoutArguments = PointBuffer(V1Namespace(**NAMESPACE))
        for point in makePoints():
            pointKey = createPointKey(point)
            nrExtraBytes = withArguments.calculateNrExtraBytes(point, pointKey=pointKey)
            self.assertEqual(nrExtraBytes, withArguments.calculateNrExtraBytes(point))
            withArguments.append(point, nrExtraBytes=nrExtraBytes, pointKey=pointKey)
            withoutArguments.append(point)
        self.assertEqual(withArguments.pointMap, withoutArguments.pointMap)
        self.assertEqual(withArguments.nrBytes, withoutArguments.nrBytes)

    def testBufferDoesNotKeepTheFieldSet(self):
        point = makePoints()[0]
        buffer = PointBuffer(V1Namespace(**NAMESPACE))
        buffer.append(point)
        point.fields["i"] = 99
        self.assertEqual(buffer.pointMap[createPointKey(point)]["i"], 0)

    def testOnePointPerBatch(self):
        # With a limit of one byte, every point after the first starts a new batch
        points = makePoints()
        bufferDict = PointBufferDict(maximumBatchSizeBytes=1)
        messages = bufferDict.writePoints(points) + bufferDict.flush()
        expected = []
        for point in points:
            single = PointBuffer(point.namespace)
            single.append(point)
            expected.append(single.toPoints()[0].toLineProtocol().encode("utf-8"))
        self.assertEqual([message.data for message in messages], expected)

    def testBatchesStayWithinTheLimit(self):
        for limit in (150, 400, 10_000_000):
            with self.subTest(limit=limit):
                bufferDict = PointBufferDict(maximumBatchSizeBytes=limit)
                messages = bufferDict.writePoints(makePoints())
                with bufferDict._lock:  # pylint: disable=protected-access
                    buffers = list(bufferDict._namespace2buffer.values())  # pylint: disable=protected-access
                    self.assertEqual(
                        bufferDict._nrBytes,  # pylint: disable=protected-access
                        sum(buffer.nrBytes for buffer in buffers),
                    )
                for buffer in buffers:
                    self.assertLinesOfTheRebuiltPoints(buffer)
                messages += bufferDict.flush()
                for message in messages:
                    lines = message.data.split(b"\n")
                    if len(lines) > 1:
                        self.assertLessEqual(sum(len(line) + 1 for line in lines), limit)
                self.assertEqual(len(messages) == 1, limit == 10_000_000)


if __name__ == "__main__":
    unittest.main()
