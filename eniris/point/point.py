#!/usr/bin/python
from dataclasses import dataclass
from collections import UserDict
from collections.abc import Mapping as _Mapping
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


class _ValidatedDict(UserDict):
    """The common base of TagSet and FieldSet: a UserDict that validates every
    key-value pair once, when it is set. Reading, iterating and copying work on the
    validated dictionary itself (self.data), without validating again.

    Subclasses define the validation in the static methods validateKey and
    validateValue.
    """

    @staticmethod
    def validateKey(key):
        """Check wether the argument is a valid key. Overridden by the subclasses."""
        raise NotImplementedError("This method should be overridden in child classes")

    @staticmethod
    def validateValue(value):
        """Check wether the argument is a valid value. Overridden by the subclasses."""
        raise NotImplementedError("This method should be overridden in child classes")

    def __setitem__(self, key, value):
        """Set a key-value pair, after validating both

        Args:
            key: A valid key
            value: A valid value
        """
        self.validateKey(key)
        self.validateValue(value)
        self.data[key] = value

    def update(self, *args, **kwds):
        """Set the key-value pairs of a mapping, an iterable of pairs and/or keyword
        arguments, like dict.update, validating every pair. A pair that fails the
        validation raises; the pairs before it are set, as with MutableMapping.update.

        This is what MutableMapping.update does, with the validation inlined: it is
        called by the constructor for every pair, so it avoids three method calls per
        pair.
        """
        if len(args) > 1:
            raise TypeError(f"update expected at most 1 positional argument, got {len(args)}")
        other = args[0] if args else ()
        data = self.data
        if type(other) is dict:
            pairs = other.items()
        elif isinstance(other, _Mapping):
            pairs = ((key, other[key]) for key in other)
        elif hasattr(other, "keys"):
            pairs = ((key, other[key]) for key in other.keys())
        else:
            pairs = other
        self._storeValidated(pairs, data)
        self._storeValidated(kwds.items(), data)

    def _storeValidated(self, pairs, data):
        """Validate each key-value pair of an iterable and store it in data, in order.
        A pair that fails the validation raises; the pairs before it are stored.

        TagSet and FieldSet override this with a cheaper check for the common types.
        """
        validateKey = self.validateKey
        validateValue = self.validateValue
        for key, value in pairs:
            validateKey(key)
            validateValue(value)
            data[key] = value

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
        new.__dict__.update(self.__dict__)
        new.__dict__["data"] = self.data.copy()
        return new

    __copy__ = copy


class TagSet(_ValidatedDict):
    """A set of measured values.
    Since a TagSet is created automatically when passing a dictionary as the 'tags'
    argument of the Point constructor, one usually does not have to instantiate
    this class directly.

    This corresponds to an InfluxDB tag set, see also:
    https://docs.influxdata.com/influxdb/v2.6/reference/key-concepts/data-elements/
    """

    @staticmethod
    def validateKey(key: str):
        """Check wether the argument is a valid tag key

        Args:
            key: Anything really

        Returns:
            None: An exception is raised when the argument is not a valid tag key
        """
        if not isinstance(key, str):
            raise TypeError("Tag key must be a string")
        # Not required by Influx, but required by Eniris
        if len(key) == 0:
            raise ValueError("Tag key must have a length of at least one character")
        # The docs state: 'Lines separated by the newline character \n represent a
        # single point in InfluxDB. Line protocol is whitespace sensitive.' See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/
        if "\n" in key:
            raise ValueError("Newline characters are not allowed in tag keys")
        # See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#naming-restrictions
        if key[0] == "_":
            raise ValueError("Tag key cannot start with an underscore character")

    @staticmethod
    def validateValue(value: str):
        """Check wether the argument is a valid tag value

        Args:
            value: Anything really

        Returns:
            None: An exception is raised when the argument is not a valid tag value
        """
        if not isinstance(value, str):
            raise TypeError("Tag value must be a string")
        # Not required by Influx, but required by Eniris
        if len(value) == 0:
            raise ValueError("Tag values must have a length of at least one character")
        # The docs state: 'Lines separated by the newline character \n represent a
        # single point in InfluxDB. Line protocol is whitespace sensitive.' See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/
        if "\n" in value:
            raise ValueError("Newline characters are not allowed in tag values")

    def _storeValidated(self, pairs, data):
        """Validate each key-value pair of an iterable and store it in data, in order.

        validateKey and validateValue are only called for a pair that is not a plain
        valid one (a non-empty str key without a leading underscore or a newline, and a
        non-empty str value without a newline). They then raise the same error as
        always, and they still decide for a subclass of str.
        """
        validateKey = self.validateKey
        validateValue = self.validateValue
        for key, value in pairs:
            if type(key) is not str or not key or key[0] == "_" or "\n" in key:
                validateKey(key)
            if type(value) is not str or not value or "\n" in value:
                validateValue(value)
            data[key] = value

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
        lst = [f"{_escapeName(k)}={_escapeName(v)}" for k, v in self.data.items()]
        lst.sort()
        return ",".join(lst)


class FieldSet(_ValidatedDict):
    """A set of measured values.
    Since a FieldSet is created automatically when passing a dictionary as the 'fields'
    argument of the Point constructor, one usually does not have to instantiate this
    class directly.

    This corresponds to an InfluxDB field set, see also:
    https://docs.influxdata.com/influxdb/v2.6/reference/key-concepts/data-elements/
    """

    @staticmethod
    def validateKey(key: str):
        """Check wether the argument is a valid field key

        Args:
            key: Anything really

        Returns:
            None: An exception is raised when the argument is not a valid field key
        """
        if not isinstance(key, str):
            raise TypeError("Field key must be a string")
        # Not required by Influx, but required by Eniris
        if len(key) == 0:
            raise ValueError("Field key must have a length of at least one character")
        # The docs state: 'Lines separated by the newline character \n represent a
        # single point in InfluxDB. Line protocol is whitespace sensitive.' See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/
        if "\n" in key:
            raise ValueError("Newline characters are not allowed in field keys")
        # See:
        # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/#naming-restrictions
        if key[0] == "_":
            raise ValueError("Field key cannot start with an underscore character")

    @staticmethod
    def validateValue(value: "bool|int|float|str"):
        """Check wether the argument is a valid field value

        Args:
            value: Anything really

        Returns:
            None: An exception is raised when the argument is not a valid field value
        """
        if isinstance(value, bool):
            pass
        elif isinstance(value, int):
            pass
        elif isinstance(value, float):
            if not math.isfinite(value):
                raise ValueError("Floats fust be finite")
        elif isinstance(value, str):
            # The docs state: 'Lines separated by the newline character \n represent
            # a single point in InfluxDB. Line protocol is whitespace sensitive.' See:
            # https://docs.influxdata.com/influxdb/v2.7/reference/syntax/line-protocol/
            if "\n" in value:
                raise ValueError("Newline characters are not allowed in field values")
        else:
            raise TypeError(
                f"Field value {str(value)} is of the type {str(type(value))}"
            )

    def _storeValidated(self, pairs, data):
        """Validate each key-value pair of an iterable and store it in data, in order.

        validateKey and validateValue are only called for a pair that is not a plain
        valid one (a non-empty str key without a leading underscore or a newline; a
        finite float, an int, a bool, or a str without a newline). They then raise the
        same error as always, and they still decide for subclasses of these types.
        """
        validateKey = self.validateKey
        validateValue = self.validateValue
        for key, value in pairs:
            if type(key) is not str or not key or key[0] == "_" or "\n" in key:
                validateKey(key)
            valueType = type(value)
            if valueType is float:
                # value - value is 0.0 for a finite float, and NaN for NaN and the
                # infinities
                if value - value != 0.0:
                    validateValue(value)
            elif (
                valueType is not int
                and valueType is not bool
                and (valueType is not str or "\n" in value)
            ):
                validateValue(value)
            data[key] = value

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
        escapeValue = FieldSet.escapeValue
        lst = [f"{_escapeName(k)}={escapeValue(v)}" for k, v in self.data.items()]
        return ",".join(lst)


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
        return (
            Point.escapeMeasurement(self._measurement)
            + ("," + self._tags.toLineProtocol() if len(self._tags) > 0 else "")
            + " "
            + self._fields.toLineProtocol()
            + (
                " " + str(int(self._time.timestamp() * 1_000_000_000))
                if self._time is not None
                else ""
            )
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
        """Returns a copy of the Point object"""
        return Point(
            namespace=self._namespace.copy(),
            measurement=self._measurement,
            time=self._time,
            tags=self._tags.copy(),
            fields=self._fields.copy(),
        )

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
