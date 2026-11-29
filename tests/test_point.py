"""Tests of the tag sets, field sets and points: validation, copies and the
line-protocol representation.

Run them from the root of the repository: python -m unittest discover -s tests
"""

import copy
import pickle
import unittest
from collections import OrderedDict, UserDict
from datetime import datetime, timezone

from eniris.point import Point
from eniris.point.namespace import Namespace, V1Namespace
from eniris.point.point import FieldSet, TagSet

NAMESPACE = {"database": "myDatabase", "retentionPolicy": "myRetentionPolicy"}
TIME = datetime(2023, 1, 1, tzinfo=timezone.utc)


def makePoint(**changes):
    arguments = {
        "namespace": dict(NAMESPACE),
        "measurement": "homeSensors",
        "time": TIME,
        "tags": {"id": "livingroomSensor", "floor": "ground"},
        "fields": {"temp_C": 18.5, "humidity_perc": 20, "open": False, "mode": "auto"},
    }
    arguments.update(changes)
    return Point(**arguments)


class TestValidation(unittest.TestCase):
    """Every way of setting pairs validates them, with the same errors as before."""

    def assertValidatesLikeSetitem(self, cls, key, value, error):
        for build in (
            lambda: cls({key: value}),
            lambda: cls([(key, value)]),
            lambda: cls(OrderedDict([(key, value)])),
            lambda: cls(UserDict({key: value})),
        ):
            with self.assertRaises(error):
                build()
        empty = cls()
        with self.assertRaises(error):
            empty[key] = value
        with self.assertRaises(error):
            empty.update({key: value})
        self.assertEqual(dict(empty), {})

    def testInvalidTags(self):
        self.assertValidatesLikeSetitem(TagSet, 5, "a", TypeError)
        self.assertValidatesLikeSetitem(TagSet, "", "a", ValueError)
        self.assertValidatesLikeSetitem(TagSet, "_id", "a", ValueError)
        self.assertValidatesLikeSetitem(TagSet, "a\nb", "a", ValueError)
        self.assertValidatesLikeSetitem(TagSet, "id", 3, TypeError)
        self.assertValidatesLikeSetitem(TagSet, "id", "", ValueError)
        self.assertValidatesLikeSetitem(TagSet, "id", "a\nb", ValueError)

    def testInvalidFields(self):
        self.assertValidatesLikeSetitem(FieldSet, 5, 1.0, TypeError)
        self.assertValidatesLikeSetitem(FieldSet, "_x", 1.0, ValueError)
        self.assertValidatesLikeSetitem(FieldSet, "x", float("nan"), ValueError)
        self.assertValidatesLikeSetitem(FieldSet, "x", float("inf"), ValueError)
        self.assertValidatesLikeSetitem(FieldSet, "x", "a\nb", ValueError)
        self.assertValidatesLikeSetitem(FieldSet, "x", None, TypeError)
        self.assertValidatesLikeSetitem(FieldSet, "x", [1.0], TypeError)

    def testKeywordArgumentsAreValidated(self):
        self.assertEqual(dict(TagSet(id="a")), {"id": "a"})
        with self.assertRaises(TypeError):
            TagSet(id=3)
        with self.assertRaises(ValueError):
            FieldSet(x=float("nan"))

    def testPointConstructionValidates(self):
        with self.assertRaises(TypeError):
            makePoint(tags={"id": 3})
        with self.assertRaises(ValueError):
            makePoint(fields={"temp_C": float("nan")})

    def testUpdateSetsThePairsBeforeAnInvalidOne(self):
        # As MutableMapping.update does: the pairs before the invalid one are set
        tags = TagSet({"a": "1"})
        with self.assertRaises(TypeError):
            tags.update([("b", "2"), ("c", 3), ("d", "4")])
        self.assertEqual(dict(tags), {"a": "1", "b": "2"})

    def testUpdateTakesAtMostOnePositionalArgument(self):
        with self.assertRaises(TypeError):
            TagSet().update({"a": "1"}, {"b": "2"})

    def testValidValuesAreKept(self):
        fields = FieldSet({"f": 1.5, "i": 2, "b": True, "s": "text", "z": -0.0})
        self.assertEqual(dict(fields), {"f": 1.5, "i": 2, "b": True, "s": "text", "z": -0.0})
        self.assertIs(type(fields["b"]), bool)
        self.assertIs(type(fields["i"]), int)


class TestViews(unittest.TestCase):
    def testKeysItemsValuesFollowChanges(self):
        fields = FieldSet({"a": 1.0})
        keys, items, values = fields.keys(), fields.items(), fields.values()
        fields["b"] = 2.0
        self.assertEqual(list(keys), ["a", "b"])
        self.assertEqual(list(items), [("a", 1.0), ("b", 2.0)])
        self.assertEqual(list(values), [1.0, 2.0])
        self.assertIn(("b", 2.0), items)
        self.assertEqual(items, {"a": 1.0, "b": 2.0}.items())
        del fields["a"]
        self.assertEqual(len(keys), 1)

    def testDictOfASet(self):
        self.assertEqual(dict(TagSet({"id": "x"})), {"id": "x"})
        self.assertEqual(frozenset(TagSet({"id": "x"}).items()), frozenset({("id", "x")}))


class TestCopies(unittest.TestCase):
    def assertIndependentSet(self, original, duplicate):
        self.assertIs(type(duplicate), type(original))
        self.assertEqual(duplicate, original)
        self.assertIsNot(duplicate.data, original.data)

    def testSetCopy(self):
        for original in (TagSet({"id": "x"}), FieldSet({"v": 1.0})):
            for duplicate in (original.copy(), copy.copy(original), copy.deepcopy(original)):
                self.assertIndependentSet(original, duplicate)

    def testCopyOfASetValidatesLaterChanges(self):
        duplicate = FieldSet({"v": 1.0}).copy()
        with self.assertRaises(ValueError):
            duplicate["w"] = float("nan")

    def testCopyOfASetKeepsOtherAttributes(self):
        tags = TagSet({"id": "x"})
        tags.label = "kept"
        self.assertEqual(tags.copy().label, "kept")

    def assertIndependentPoint(self, original, duplicate):
        self.assertEqual(duplicate, original)
        self.assertEqual(duplicate.toLineProtocol(), original.toLineProtocol())
        self.assertIsInstance(duplicate.tags, TagSet)
        self.assertIsInstance(duplicate.fields, FieldSet)
        self.assertIsNot(duplicate.namespace, original.namespace)
        self.assertIsNot(duplicate.tags, original.tags)
        self.assertIsNot(duplicate.fields, original.fields)
        duplicate.namespace.retentionPolicy = "otherRetentionPolicy"
        duplicate.tags["id"] = "saunaSensor"
        duplicate.fields["temp_C"] = 40.0
        del duplicate.fields["mode"]
        self.assertEqual(original.namespace.retentionPolicy, "myRetentionPolicy")
        self.assertEqual(original.tags["id"], "livingroomSensor")
        self.assertEqual(original.fields["temp_C"], 18.5)
        self.assertIn("mode", original.fields)

    def testPointCopy(self):
        original = makePoint()
        self.assertIndependentPoint(original, original.copy())

    def testPointDeepcopy(self):
        original = makePoint()
        self.assertIndependentPoint(original, copy.deepcopy(original))

    def testDeepcopyKeepsSharedPointsShared(self):
        point = makePoint()
        first, second = copy.deepcopy([point, point])
        self.assertIs(first, second)
        self.assertIsNot(first, point)

    def testDeepcopyWithoutTime(self):
        original = makePoint(time=None)
        duplicate = copy.deepcopy(original)
        self.assertIsNone(duplicate.time)
        self.assertEqual(duplicate, original)

    def testPickle(self):
        original = makePoint()
        self.assertIndependentPoint(original, pickle.loads(pickle.dumps(original)))


class TestSubclassesAndExtras(unittest.TestCase):
    """What is not a plain point of this package's own classes is copied as
    copy.deepcopy and UserDict copy it."""

    def testDeepcopyOfAPointSubclass(self):
        class SourcedPoint(Point):
            pass

        original = SourcedPoint(dict(NAMESPACE), "m", TIME, {"id": "a"}, {"v": 1.0})
        original.sources = ["meter"]
        duplicate = copy.deepcopy(original)
        self.assertIs(type(duplicate), SourcedPoint)
        self.assertEqual(duplicate, original)
        self.assertEqual(duplicate.sources, ["meter"])
        self.assertIsNot(duplicate.sources, original.sources)
        self.assertIsNot(duplicate.tags, original.tags)

    def testDeepcopyOfAPointSubclassWithSlots(self):
        class SlottedPoint(Point):
            __slots__ = ("source",)

        original = SlottedPoint(dict(NAMESPACE), "m", TIME, {"id": "a"}, {"v": 1.0})
        original.source = ["meter"]
        duplicate = copy.deepcopy(original)
        self.assertIs(type(duplicate), SlottedPoint)
        self.assertEqual(duplicate.source, ["meter"])
        self.assertIsNot(duplicate.source, original.source)

    def testASubclassKeepsItsOwnDeepcopy(self):
        class CountingPoint(Point):
            copies = 0

            def __deepcopy__(self, memo):
                CountingPoint.copies += 1
                return self.copy()

        class SubCountingPoint(CountingPoint):
            pass

        copy.deepcopy(CountingPoint(dict(NAMESPACE), "m", TIME, {}, {"v": 1.0}))
        copy.deepcopy(SubCountingPoint(dict(NAMESPACE), "m", TIME, {}, {"v": 1.0}))
        self.assertEqual(CountingPoint.copies, 2)

    def testDeepcopyOfAPointWithAnAttributeOfItsOwn(self):
        original = makePoint()
        original.sources = ["meter"]
        duplicate = copy.deepcopy(original)
        self.assertEqual(duplicate.sources, ["meter"])
        self.assertIsNot(duplicate.sources, original.sources)
        self.assertEqual(duplicate, original)

    def testDeepcopyOfAPointInANamespaceOfAnotherClass(self):
        class OtherNamespace(Namespace):
            # No copy() of its own: Namespace.copy() raises NotImplementedError
            def __init__(self, name):
                self.name = name

        original = Point(OtherNamespace("n"), "m", TIME, {"id": "a"}, {"v": 1.0})
        duplicate = copy.deepcopy(original)
        self.assertIs(type(duplicate.namespace), OtherNamespace)
        self.assertEqual(duplicate.namespace.name, "n")
        self.assertIsNot(duplicate.namespace, original.namespace)

    def testASetSubclassSetsEveryPairWithItsOwnSetitem(self):
        class LowerTagSet(TagSet):
            def __setitem__(self, key, value):
                super().__setitem__(key, value.lower() if isinstance(value, str) else value)

        tags = LowerTagSet({"a": "X"})
        tags.update({"b": "Y"}, c="Z")
        self.assertEqual(dict(tags), {"a": "x", "b": "y", "c": "z"})
        duplicate = tags.copy()
        self.assertIs(type(duplicate), LowerTagSet)
        self.assertEqual(dict(duplicate), {"a": "x", "b": "y", "c": "z"})
        with self.assertRaises(TypeError):
            LowerTagSet({"a": 3})

    def testThePlainPointTakesTheShortcut(self):
        # This package's own deep copy shares the immutable datetime, where
        # copy.deepcopy's default makes a new one: proof that the plain point is
        # copied without walking its values, and the other ones are not
        plain = makePoint()
        self.assertIs(copy.deepcopy(plain).time, plain.time)
        withAttribute = makePoint()
        withAttribute.sources = []
        self.assertIsNot(copy.deepcopy(withAttribute).time, withAttribute.time)


class TestLineProtocol(unittest.TestCase):
    def testEscapedAndSorted(self):
        point = Point(
            V1Namespace(database="db", retentionPolicy="rp"),
            "my measurement,x",
            TIME,
            {"z key": "a,b", "a=key": "c d", "m": "back\\slash"},
            {"f 1": 1.5, "i": 2, "b": True, "s": 'say "hi"', "e=": False},
        )
        self.assertEqual(
            point.toLineProtocol(),
            "my\\ measurement\\,x,a\\=key=c\\ d,m=back\\\\slash,z\\ key=a\\,b "
            'f\\ 1=1.5,i=2i,b=T,s="say \\"hi\\"",e\\==F 1672531200000000000',
        )

    def testWithoutTagsAndTime(self):
        point = Point(dict(NAMESPACE), "m", None, {}, {"v": 1.0})
        self.assertEqual(point.toLineProtocol(), "m v=1.0")


if __name__ == "__main__":
    unittest.main()
