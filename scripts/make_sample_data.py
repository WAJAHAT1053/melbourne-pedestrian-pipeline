"""Build the synthetic sample lake in data/sample by running the real ingest code
against a fake HTTP session. Used by CI and for working offline.

    python -m scripts.make_sample_data
"""

import datetime as dt
import logging
import shutil
from pathlib import Path

from pipeline import ingest
from pipeline.sample import FakeSession, sample_counts, sample_sensors

END = dt.date(2026, 12, 27)
START = END - dt.timedelta(days=89)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    out = Path("data/sample")
    shutil.rmtree(out, ignore_errors=True)
    session = FakeSession(sample_counts(START, END), sample_sensors())
    ingest.run(out, since=START, session=session, today=END)
    (out / "SAMPLE_DATA.txt").write_text("Synthetic data for tests and offline demos. Not real pedestrian counts.\n")


if __name__ == "__main__":
    main()
