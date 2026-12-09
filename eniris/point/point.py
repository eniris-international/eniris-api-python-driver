#!/usr/bin/python
from dataclasses import dataclass
from collections import UserDict
from datetime import datetime
import math
from typing import Mapping, Union

from eniris.point.namespace import Namespace


def _escapeName(name: str) -> str:
    """Escape a tag key, a tag value or a field key for the line protocol: a backslash,
    a comma, an equals sign and a space get a backslash in front.

    Most names contain none of these, so they are looked for first: four substring
    searches cost less than four str.replace calls that would each copy the name.
    """
    if "\\" in name or "," in name or "=" in name or " " in name:
        # Not strictly required, but best to do to avoid nonsense when a name ends with
        # a backslash. See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#escaping-backslashes
        name = name.replace("\\", "\\\\")
        # See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#special-characters
        return name.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")
    return name


# The line protocol is laid out by the three functions below, and nowhere else. They
# take plain key-value pairs, so that the buffered writers can make a line from what
# they hold, without building a Point for it first.


def _tagsToLineProtocol(tags) -> str:
    """The line-protocol representation of an iterable of valid tag key-value pairs:
    the escaped pairs, sorted and separated by commas."""
    lst = [f"{_escapeName(k)}={_escapeName(v)}" for k, v in tags]
    lst.sort()
    return ",".join(lst)


def _fieldsToLineProtocol(fields) -> str:
    """The line-protocol representation of an iterable of valid field key-value
    pairs: the escaped pairs, in their order and separated by commas."""
    escapeValue = FieldSet.escapeValue
    return ",".join([f"{_escapeName(k)}={escapeValue(v)}" for k, v in fields])


def _toLineProtocol(measurement: str, tags, fields, time: "datetime|None") -> str:
    """The line-protocol representation of a point, given its valid measurement, its
    tag and field key-value pairs and its time."""
    tagsLine = _tagsToLineProtocol(tags)
    return (
        Point.escapeMeasurement(measurement)
        + ("," + tagsLine if tagsLine else "")
        + " "
        + _fieldsToLineProtocol(fields)
        + (
            " " + str(int(time.timestamp() * 1_000_000_000))
            if time is not None
            else ""
        )
    )


class _ValidatedDict(UserDict):
    """The common base of TagSet and FieldSet: a UserDict that validates every
    key-value pair once, when it is set. Reading, iterating and copying work on the
    validated dictionary itself (self.data), without validating again.

    Subclasses define the validation once, in the static methods validateKeys and
    validateValues. These take an iterable, so that a whole dictionary is validated
    by two calls instead of two calls per pair. validateKey and validateValue check
    a single key or value with those two.
    """

    @staticmethod
    def validateKeys(keys):
        """Check wether every element of an iterable is a valid key. Overridden by
        the subclasses."""
        raise NotImplementedError("This method should be overridden in child classes")

    @staticmethod
    def validateValues(values):
        """Check wether every element of an iterable is a valid value. Overridden by
        the subclasses."""
        raise NotImplementedError("This method should be overridden in child classes")

    @classmethod
    def validateKey(cls, key):
        """Check wether the argument is a valid key: validateKeys for a single key.
        Code written for eniris 0.9.5 and before calls it.

        Returns:
            None: An exception is raised when the argument is not a valid key
        """
        cls.validateKeys((key,))

    @classmethod
    def validateValue(cls, value):
        """Check wether the argument is a valid value: validateValues for a single
        value. Code written for eniris 0.9.5 and before calls it.

        Returns:
            None: An exception is raised when the argument is not a valid value
        """
        cls.validateValues((value,))

    def __setitem__(self, key, value):
        """Set a key-value pair, after validating both

        Args:
            key: A valid key
            value: A valid value
        """
        self.validateKeys((key,))
        self.validateValues((value,))
        self.data[key] = value

    def update(self, *args, **kwds):
        """Set the key-value pairs of a mapping, an iterable of pairs and/or keyword
        arguments, like dict.update, validating every pair. A pair that fails the
        validation raises; the pairs before it are set, as with MutableMapping.update.

        A plain dict is validated as a whole and then stored as a whole, which is
        what makes a new set cheap: the constructor sets its pairs through this
        method. Everything else is set pair by pair.
        """
        if len(args) == 1 and not kwds and type(args[0]) is dict:
            pairs = args[0]
            try:
                self.validateKeys(pairs)
                self.validateValues(pairs.values())
            except (TypeError, ValueError):
                # Set pair by pair below: that sets the pairs before the invalid one
                # and raises its error
                pass
            else:
                self.data.update(pairs)
                return
        super().update(*args, **kwds)

    def keys(self):
        """The keys, as a view of the underlying dictionary"""
        return self.data.keys()

    def items(self):
        """The key-value pairs, as a view of the underlying dictionary"""
        return self.data.items()

    def values(self):
        """The values, as a view of the underlying dictionary"""
        return self.data.values()

    def copy(self):
        """Return a copy, of the same class. The pairs are validated already, so they
        are copied as they are: UserDict.copy would validate every pair again."""
        new = self.__class__.__new__(self.__class__)
        new.data = self.data.copy()
        return new

    __copy__ = copy


def _validateKeys(keys, kind: str):
    """Check wether every element of an iterable is a valid tag or field key: the two
    have the same rules.

    Args:
        keys: An iterable of anything really
        kind: "Tag" or "Field", for the message of the exception

    Returns:
        None: An exception is raised at the first element that is not a valid key
    """
    for key in keys:
        if not isinstance(key, str):
            raise TypeError(f"{kind} key must be a string")
        # Not required by Influx, but required by Eniris
        if not key:
            raise ValueError(f"{kind} key must have a length of at least one character")
        # The docs state: 'Lines separated by the newline character \n represent a
        # single point in InfluxDB. Line protocol is whitespace sensitive.' See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/
        if "\n" in key:
            raise ValueError(f"Newline characters are not allowed in {kind.lower()} keys")
        # See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#naming-restrictions
        if key[0] == "_":
            raise ValueError(f"{kind} key cannot start with an underscore character")


class TagSet(_ValidatedDict):
    """A set of measured values.
    Since a TagSet is created automatically when passing a dictionary as the 'tags'
    argument of the Point constructor, one usually does not have to instantiate
    this class directly.

    This corresponds to an InfluxDB tag set, see also:
    https://docs.influxdata.com/influxdb/v2.6/reference/key-concepts/data-elements/
    """

    @staticmethod
    def validateKeys(keys):
        """Check wether every element of an iterable is a valid tag key

        Args:
            keys: An iterable of anything really

        Returns:
            None: An exception is raised at the first element that is not a valid
                tag key
        """
        _validateKeys(keys, "Tag")

    @staticmethod
    def validateValues(values):
        """Check wether every element of an iterable is a valid tag value

        Args:
            values: An iterable of anything really

        Returns:
            None: An exception is raised at the first element that is not a valid
                tag value
        """
        for value in values:
            if not isinstance(value, str):
                raise TypeError("Tag value must be a string")
            # Not required by Influx, but required by Eniris
            if not value:
                raise ValueError("Tag values must have a length of at least one character")
            # The docs state: 'Lines separated by the newline character \n represent a
            # single point in InfluxDB. Line protocol is whitespace sensitive.' See:
            # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/
            if "\n" in value:
                raise ValueError("Newline characters are not allowed in tag values")

    @staticmethod
    def escapeKey(key: str):
        """Convert a tag key into its line-protocol representation, escaping
        any problematic characters
        See also:
        https://docs.influxdata.com/influxdb/v2.6/reference/syntax/line-protocol

        Args:
            key (str): A valid tag key

        Returns:
            str: The line-protocol representation of the tag key
        """
        return _escapeName(key)

    @staticmethod
    def escapeValue(value: str):
        """Convert a tag value into its line-protocol representation
        See also:
        https://docs.influxdata.com/influxdb/v2.6/reference/syntax/line-protocol

        Args:
            value (str): A valid tag value

        Returns:
            str: The line-protocol representation of the tag value
        """
        return _escapeName(value)

    def toLineProtocol(self):
        """Convert a tag set into its line-protocol representation
        See also:
        https://docs.influxdata.com/influxdb/v2.6/reference/syntax/line-protocol

        Returns:
            str: The line-protocol representation of the tag set
        """
        return _tagsToLineProtocol(self.data.items())


class FieldSet(_ValidatedDict):
    """A set of measured values.
    Since a FieldSet is created automatically when passing a dictionary as the 'fields'
    argument of the Point constructor, one usually does not have to instantiate this
    class directly.

    This corresponds to an InfluxDB field set, see also:
    https://docs.influxdata.com/influxdb/v2.6/reference/key-concepts/data-elements/
    """

    @staticmethod
    def validateKeys(keys):
        """Check wether every element of an iterable is a valid field key

        Args:
            keys: An iterable of anything really

        Returns:
            None: An exception is raised at the first element that is not a valid
                field key
        """
        _validateKeys(keys, "Field")

    @staticmethod
    def validateValues(values):
        """Check wether every element of an iterable is a valid field value

        Args:
            values: An iterable of anything really

        Returns:
            None: An exception is raised at the first element that is not a valid
                field value
        """
        for value in values:
            if isinstance(value, float):
                if not math.isfinite(value):
                    raise ValueError("Floats fust be finite")
            elif isinstance(value, str):
                # The docs state: 'Lines separated by the newline character \n
                # represent a single point in InfluxDB. Line protocol is whitespace
                # sensitive.' See:
                # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/
                if "\n" in value:
                    raise ValueError("Newline characters are not allowed in field values")
            # A bool is an int
            elif not isinstance(value, int):
                raise TypeError(
                    f"Field value {str(value)} is of the type {str(type(value))}"
                )

    @staticmethod
    def escapeKey(key: str):
        """Convert a field key into its line-protocol representation, escaping any
        problematic characters. See also:
        https://docs.influxdata.com/influxdb/v2.6/reference/syntax/line-protocol

        Args:
            key (str): A valid field key

        Returns:
            str: The line-protocol representation of the field key
        """
        return _escapeName(key)

    @staticmethod
    def escapeValue(value: "bool|int|float|str"):
        """Convert a field value into its line-protocol representation
        See also:
        https://docs.influxdata.com/influxdb/v2.6/reference/syntax/line-protocol

        Args:
            value (str): A valid field value

        Returns:
            str: The line-protocol representation of the field value
        """
        # The exact types first: one type() call each instead of up to four isinstance
        # calls. Subclasses (and invalid values) go through the isinstance checks below
        valueType = type(value)
        if valueType is float:
            return str(value)
        if valueType is int:
            return f"{value}i"
        if valueType is bool:
            return "T" if value else "F"
        if valueType is str:
            if "\\" in value or '"' in value:
                # See:
                # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#special-characters
                value = value.replace("\\", "\\\\").replace('"', '\\"')
            return '"' + value + '"'
        if isinstance(value, bool):
            return "T" if value else "F"
        if isinstance(value, int):
            return f"{value}i"
        if isinstance(value, float):
            return str(value)
        if isinstance(value, str):
            # See:
            # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#special-characters
            return '"' + str(value).replace("\\", "\\\\").replace('"', '\\"') + '"'
        raise TypeError("Field value is not of a valid type")

    def toLineProtocol(self):
        """Convert a field set into its line-protocol representation
        See also:
        https://docs.influxdata.com/influxdb/v2.6/reference/syntax/line-protocol

        Returns:
            str: The line-protocol representation of the field set
        """
        return _fieldsToLineProtocol(self.data.items())


@dataclass
class Point:
    """One or more measured values sharing a single entity and timestamp.

    A point is stored in a 'measurement' (similar to a table in Excel) which is
    stored in a namespace. Each point has a single timestamp and some tags. These
    tags identify its source as well as other categorical properties which
    might be useful when querying the data. A point must also specify at least one
    field, containing the actual measured data.

    This corresponds to an InfluxDB point, see also:
    https://docs.influxdata.com/influxdb/v2.6/reference/key-concepts/data-elements/

    Example:
      >>> from eniris.point import point
      >>>
      >>> from datetime import datetime
      >>>
      >>> ns = {'database': 'myDatabase', 'retentionPolicy': 'myRetentionPolicy'}
      >>> dt = datetime(2023, 1, 1)
      >>> p0 = Point(ns, 'homeSensors', dt, {'id': 'livingroomSensor'}, {'temp_C': 18., 'humidity_perc': 20.})
      >>> p1 = Point(ns, 'homeSensors', dt, {'id': 'saunaSensor'}, {'temp_C': 40., 'humidity_perc': 90.})
      >>> print(p0)
      Point(namespace=V1Namespace(database='myDatabase', retentionPolicy='myRetentionPolicy'), measurement='homeSensors', time=datetime.datetime(2023, 1, 1, 0, 0), tags={'id': 'livingroomSensor'}, fields={'temp_C': 18.0, 'humidity_perc': 20.0})
    """

    namespace: Namespace
    measurement: str
    time: datetime
    tags: TagSet
    fields: FieldSet

    def __init__(
        self,
        namespace: "Namespace|dict",
        measurement: str,
        time: "datetime|None",
        tags: "Union[TagSet,Mapping[str, str]]",
        fields: "FieldSet|Mapping[str, bool|int|float|str]",
    ):
        self.namespace = namespace  # type: ignore
        self.measurement = measurement
        self.time = time  # type: ignore
        self.tags = tags  # type: ignore
        self.fields = fields  # type: ignore

    @staticmethod
    def validateNamespace(namespace: Namespace):
        """Check wether the argument is a valid namespace object

        Args:
            namespace: Anything really

        Returns:
            None: An exception is raised when the argument is not a
                valid namespace object
        """
        if not isinstance(namespace, Namespace):
            raise ValueError("Namespace must be a Namespace object")

    @property  # type: ignore
    def namespace(self) -> Namespace:
        """Get the namespace of the point

        Returns:
            eniris.point.Namespace
        """
        return self._namespace

    @namespace.setter
    def namespace(self, namespace: "Namespace|dict"):
        """Set the namespace of the point

        Args:
            namespace (eniris.point.Namespace|dict): A namespace object,
                or a JSON representation of a namespace object
        """
        namespace = (
            Namespace.create(**namespace) if isinstance(namespace, dict) else namespace
        )
        Point.validateNamespace(namespace)
        self._namespace = namespace

    @staticmethod
    def validateMeasurement(measurement: str):
        """Check wether the argument is a valid measurement name

        Args:
            measurement: Anything really

        Returns:
            None: An exception is raised when the argument is not a valid
                measurement name
        """
        if not isinstance(measurement, str):
            raise ValueError("Measurement name must be a string")
        # Not required by Influx, but required by Eniris
        if len(measurement) == 0:
            raise ValueError(
                "Measurement name must have a length of at least one character"
            )
        # The docs state: 'Lines separated by the newline character \n represent a
        # single point in InfluxDB. Line protocol is whitespace sensitive.' See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/
        if "\n" in measurement:
            raise ValueError("Newline characters are not allowed in measurement name")
        # See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#naming-restrictions
        if measurement[0] == "_":
            raise ValueError(
                "Measurement name cannot start with an underscore character"
            )

    @staticmethod
    def escapeMeasurement(measurement: str):
        """Convert a measurement name into its line-protocol representation, escaping
        any problematic characters. See also:
        https://docs.influxdata.com/influxdb/v2.6/reference/syntax/line-protocol

        Args:
            measurement (str): A valid measurement name

        Returns:
            str: The line-protocol representation of the measurement name
        """
        # Most names need no escape: look for the characters before copying the name
        if "\\" not in measurement and "," not in measurement and " " not in measurement:
            return measurement
        # Not strictly required, but best to do to avoid nonsense when the measurement
        # name ends with a backslash. See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#escaping-backslashes
        measurement = measurement.replace("\\", "\\\\")
        # See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#special-characters
        return measurement.replace(",", "\\,").replace(" ", "\\ ")

    @property  # type: ignore
    def measurement(self):
        """Get the measurement of the point

        Returns:
            str
        """
        return self._measurement

    @measurement.setter
    def measurement(self, measurement: str):
        """Set the measurement of the point

        Args:
            measurement (str): A string
        """
        Point.validateMeasurement(measurement)
        self._measurement = measurement

    @staticmethod
    def validateTime(time: "datetime|None"):
        """Check wether the argument is a valid datetime object

        Args:
            time: Anything really

        Returns:
            None: An exception is raised when the argument is not a
                valid datetime object
        """
        if time is not None and not isinstance(time, datetime):
            raise ValueError("Time must be either None or a datetime object")

    @property  # type: ignore
    def time(self):
        """Get the time of the point

        Returns:
            datetime
        """
        return self._time

    @time.setter
    def time(self, time: "str|datetime|None"):
        """Set the time of the point

        Args:
            time (str|datetime|None): A string in the "%Y-%m-%dT%H:%M:%S.%f%z" format,
                a datetime object or None it the timestamp should be the moment when
                the data is consumed by the receiving system
        """
        if isinstance(time, str):
            time = datetime.strptime(time, "%Y-%m-%dT%H:%M:%S.%f%z")
        Point.validateTime(time)
        self._time = time

    @property  # type: ignore
    def tags(self):
        """Get the tag set of the point

        Returns:
            eniris.point.TagSet
        """
        return self._tags

    @tags.setter
    def tags(self, tags: "TagSet|Mapping[str, str]"):
        """Set the tag set of the point

        Args:
            tags (eniris.point.TagSet|Mapping[str, str]): A TagSet object or a
                Mapping where both the keys and values are strings
        """
        self._tags = tags if isinstance(tags, TagSet) else TagSet(tags)

    @property  # type: ignore
    def fields(self):
        """Get the field set of the point

        Returns:
            eniris.point.FieldSet
        """
        return self._fields

    @fields.setter
    def fields(self, fields: "FieldSet|Mapping[str, bool|int|float|str]"):
        """Set the field set of the point

        Args:
            fields (eniris.point.FieldSet|Mapping[str, bool|int|float|str]): A TagSet
                object or a Mapping where the keys are strings and the values are
                booleans, integers, floats or strings
        """
        self._fields = fields if isinstance(fields, FieldSet) else FieldSet(fields)

    def toLineProtocol(self):
        """Convert a point into its line-protocol representation
        See also:
        https://docs.influxdata.com/influxdb/v2.6/reference/syntax/line-protocol

        Returns:
            str: The line-protocol representation of the measurement name
        """
        return _toLineProtocol(
            self._measurement,
            self._tags.data.items(),
            self._fields.data.items(),
            self._time,
        )

    def toJson(self):
        """Return a JSON dumpable representation of the telemessage

        Returns:
            A dictionary with the properties 'namespace', 'measurement', 'time',
            'tags' and 'fields'.
            The time will be represented as a string in the "%Y-%m-%dT%H:%M:%S.%f%z"
            format
        """
        return {
            "namespace": self._namespace.toJson(),
            "measurement": self._measurement,
            "time": self._time.isoformat() if self._time is not None else None,
            "tags": dict(self._tags),
            "fields": dict(self._fields),
        }
        
    def copy(self):
        """Returns a copy of the Point object. Its parts are validated already, so
        they are set as they are: the constructor would validate them again."""
        new = Point.__new__(Point)
        new._namespace = self._namespace.copy()
        new._measurement = self._measurement
        new._time = self._time
        new._tags = self._tags.copy()
        new._fields = self._fields.copy()
        return new

    def __deepcopy__(self, memo):
        """Return a deep copy of the Point object, for copy.deepcopy

        Everything a point holds besides its namespace, tag set and field set is
        immutable: a str measurement, str tags, bool, int, float or str fields and a
        datetime. So a copy of those three is a deep copy, without copy.deepcopy
        walking every value.
        """
        result = self.copy()
        memo[id(self)] = result
        return result
