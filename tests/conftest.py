from __future__ import annotations

import struct
from pathlib import Path

import pytest

from chronodb import faults
from chronodb.db import DB, Options
from chronodb.fs import MemFileSystem
from chronodb.labels import make_labels

FIXTURES = Path(__file__).parent / "fixtures"


def bits(values):
    """Floats as raw 64-bit patterns, so NaN == NaN and -0.0 != 0.0."""
    return [struct.unpack(">Q", struct.pack(">d", v))[0] for v in values]


def lab(name: str, **labels: str):
    return make_labels({"__name__": name, **labels})


@pytest.fixture(autouse=True)
def no_planted_bugs():
    faults.activate(None)
    yield
    faults.activate(None)


@pytest.fixture
def memfs():
    return MemFileSystem(seed=1)


@pytest.fixture
def small_options():
    """Tiny block range and chunks, so a few hundred samples exercise everything."""
    return Options(block_range=1000, max_chunk_samples=10, wal_segment_bytes=2048)


@pytest.fixture
def db(memfs, small_options):
    database = DB.open(fs=memfs, options=small_options)
    yield database
    database.close()


def dump(database: DB) -> dict:
    return {labels: (ts, bits(vs)) for labels, ts, vs in database.select([])}
