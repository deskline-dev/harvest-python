"""Quickstart: list time-entries from a connected Harvest account.

Run with DESKLINE_API_KEY set and an end user ID:
    python examples/quickstart.py cons_...
"""

import sys

from deskline_harvest import DesklineHarvestClient


def main() -> None:
    client = DesklineHarvestClient()
    api = client.for_consumer(sys.argv[1])
    for record in api.iterate_time_entries(limit=50):
        print(record["id"])


if __name__ == "__main__":
    main()
