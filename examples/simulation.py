r"""Upload recordings from a simulation run and annotate three failures.

Set FOXGLOVE_API_KEY to an organization API key that can create and read
sessions, upload recordings, and create events. Define three string properties
for sessions in your organization (software_version, scenario, and result).

Use a new session key and files with distinct names. Supply the UTC times of
the collision, lane departure, and planner timeout in that order.

python examples/simulation.py prj_1 nightly-481-scenario-42 front.mcap rear.mcap \
    --times 2026-01-01T00:00:01Z 2026-01-01T00:00:02Z 2026-01-01T00:00:03Z
"""

import argparse
import os
import time
from pathlib import Path

import arrow

from foxglove.client import Client


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("project_id")
    parser.add_argument("key")
    parser.add_argument("files", nargs="+", type=Path)
    parser.add_argument(
        "--times",
        nargs=3,
        required=True,
        type=arrow.get,
        metavar=("COLLISION", "LANE_DEPARTURE", "PLANNER_TIMEOUT"),
    )
    args = parser.parse_args()
    if len({path.name for path in args.files}) != len(args.files):
        parser.error("Use distinct filenames for the session manifest")
    client = Client(token=os.environ["FOXGLOVE_API_KEY"])
    session = client.create_session(
        project_id=args.project_id,
        key=args.key,
        properties={
            "software_version": "v2.4",
            "scenario": "unprotected-left-turn",
            "result": "failed",
        },
        manifest=[{"filename": path.name} for path in args.files],
    )
    for path in args.files:
        with path.open("rb") as data:
            upload = client.upload_data(
                project_id=args.project_id,
                session_id=session["id"],
                filename=path.name,
                data=data,
            )
        if not 200 <= upload["code"] < 300:
            raise RuntimeError(f"Upload failed for {path} (HTTP {upload['code']})")

    deadline = time.monotonic() + 600
    while True:
        items = client.get_session_manifest(
            project_id=args.project_id, session_id=session["id"]
        )["items"]
        if any(item["status"] in ("failed", "conflict") for item in items):
            raise RuntimeError(f"Import failed for {args.key}: {items}")
        if len(items) == len(args.files) and all(
            item["status"] == "complete" for item in items
        ):
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Imports incomplete for {args.key}: {items}")
        time.sleep(5)

    result = client.batch_events(
        project_id=args.project_id,
        create=[
            {
                "session_id": session["id"],
                "start": when.datetime,
                "metadata": {"failure": name},
            }
            for name, when in zip(
                ("collision", "lane_departure", "planner_timeout"), args.times
            )
        ],
    )
    print(session["id"], [event["id"] for event in result["created"]])


if __name__ == "__main__":
    main()
