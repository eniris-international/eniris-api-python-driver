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
from eniris.point.namespace import V1Namespace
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


class TestSingleKeyAndValueValidators(unittest.TestCase):
    """validateKey and validateValue, which code written for eniris 0.9.5 and before
    calls, check one key or value with the rules of validateKeys and validateValues."""

    KEYS = [5, None, "", "a\nb", "_a", "a", "a b", "a,b=c"]
    TAG_VALUES = [3, None, "", "a\nb", "a", "_a", "a b"]
    FIELD_VALUES = [None, [1.0], b"x", 1j, float("nan"), float("-inf"), "a\nb",
                    1.5, -0.0, 2, True, "", "text"]

    def assertSameAsTheIterableForm(self, single, iterable, item):
        try:
            iterable((item,))
        except (TypeError, ValueError) as error:
            with self.assertRaises(type(error)) as raised:
                single(item)
            self.assertEqual(str(raised.exception), str(error))
        else:
            self.assertIsNone(single(item))

    def testOnTheClassAndOnASet(self):
        owners = [(TagSet, self.TAG_VALUES), (TagSet({"id": "a"}), self.TAG_VALUES),
                  (FieldSet, self.FIELD_VALUES), (FieldSet({"x": 1.0}), self.FIELD_VALUES)]
        for owner, values in owners:
            for key in self.KEYS:
                with self.subTest(owner=owner, key=key):
                    self.assertSameAsTheIterableForm(
                        owner.validateKey, owner.validateKeys, key)
            for value in values:
                with self.subTest(owner=owner, value=value):
                    self.assertSameAsTheIterableForm(
                        owner.validateValue, owner.validateValues, value)

    def testTheRulesOfASubclassApply(self):
        class UpperTagSet(TagSet):
            @staticmethod
            def validateValues(values):
                TagSet.validateValues(values)
                for value in values:
                    if not value.isupper():
                        raise ValueError("Tag values must be upper case")

        UpperTagSet.validateValue("ABC")
        with self.assertRaises(ValueError):
            UpperTagSet.validateValue("abc")
        with self.assertRaises(TypeError):
            UpperTagSet.validateValue(3)

    def testOneTagValueValidatedBeforeAssigningTheData(self):
        # What the SmartgridOne controller does for every node of a status message
        base = TagSet({"type": "warning", "source": "scheduler"})
        nodeId = "battery-1"
        TagSet.validateValue(nodeId)
        tags = TagSet()
        tags.data = {"nodeId": nodeId, **base.data}
        point = makePoint(tags=tags)
        self.assertTrue(point.toLineProtocol().startswith(
            "homeSensors,nodeId=battery-1,source=scheduler,type=warning "))
        for invalid in ("", "a\nb", None):
            with self.assertRaises((TypeError, ValueError)):
                TagSet.validateValue(invalid)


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
