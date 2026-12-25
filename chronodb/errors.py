"""Exception types. Every expected failure is one of these."""


class ChronoError(Exception):
    """Base class: the command line prints these as one line, no traceback."""


class UsageError(ChronoError):
    """The caller asked for something that makes no sense (bad flag, bad value)."""


class CorruptionError(ChronoError):
    """A file on disk does not match its checksum or its format."""


class QueryError(ChronoError):
    """A query could not be parsed or evaluated."""


class LineProtocolError(ChronoError):
    """A line of input is not valid line protocol."""


class LockedError(ChronoError):
    """Another process has the database directory open."""
