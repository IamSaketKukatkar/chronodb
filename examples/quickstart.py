"""Use chronodb as a library: write a few samples, query them back.

python examples/quickstart.py
"""

import tempfile

from chronodb.db import DB
from chronodb.engine import query_range
from chronodb.labels import make_labels

with tempfile.TemporaryDirectory() as directory, DB.open(f"{directory}/db") as db:
    series = make_labels({"__name__": "room_temperature", "room": "lab"})
    start = 1_700_000_000_000  # milliseconds since 1970
    readings = [20.0, 20.5, 21.0, 21.0, 22.5, 24.0, 23.5, 22.0]
    db.append([(series, start + i * 60_000, value) for i, value in enumerate(readings)])

    # Average over the previous two minutes, evaluated every two minutes.
    result = query_range(
        db, "avg_over_time(room_temperature[2m])", start + 60_000, start + 420_000, 120_000
    )
    for one in result:
        print(one.labels)
        for t, value in one.points:
            print(f"  +{(t - start) // 60_000} min  {value}")
