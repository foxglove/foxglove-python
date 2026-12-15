import time
from datetime import datetime, timezone
from pathlib import Path

from foxglove.client import Client

# Use an organization API key with permission to create and read sessions,
# upload recordings, and create events.
token = "<YOUR API TOKEN HERE>"
project_id = "<YOUR PROJECT ID HERE>"
session_key = "nightly-481-scenario-42"
files = [Path("front.mcap"), Path("rear.mcap")]

client = Client(token=token)

# Use a new session key for each run. Define these string properties on sessions first.
session = client.create_session(
    project_id=project_id,
    key=session_key,
    properties={
        "software_version": "v2.4",
        "scenario": "unprotected-left-turn",
        "result": "failed",
    },
    manifest=[{"filename": path.name} for path in files],
)
session_id = session["id"]

# Upload each recording to the same session. Use distinct filenames.
for path in files:
    with path.open("rb") as data:
        upload = client.upload_data(
            project_id=project_id,
            session_id=session_id,
            filename=path.name,
            data=data,
        )
    if not 200 <= upload["code"] < 300:
        raise RuntimeError(f"Upload failed for {path} (HTTP {upload['code']})")

# Wait up to ten minutes for all recordings to finish importing.
deadline = time.monotonic() + 600
while True:
    manifest = client.get_session_manifest(project_id=project_id, session_id=session_id)
    statuses = [item["status"] for item in manifest["items"]]
    if "failed" in statuses or "conflict" in statuses:
        raise RuntimeError(f"Import failed for {session_key}: {manifest['items']}")
    if statuses == ["complete"] * len(files):
        break
    if time.monotonic() >= deadline:
        raise TimeoutError(f"Imports incomplete for {session_key}: {manifest['items']}")
    time.sleep(5)

# Replace these sample times with the UTC timestamps from your simulation.
failures = {
    "collision": datetime(2026, 1, 1, 0, 0, 1, tzinfo=timezone.utc),
    "lane_departure": datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc),
    "planner_timeout": datetime(2026, 1, 1, 0, 0, 3, tzinfo=timezone.utc),
}
result = client.batch_events(
    project_id=project_id,
    create=[
        {"session_id": session_id, "start": timestamp, "metadata": {"failure": name}}
        for name, timestamp in failures.items()
    ],
)
print(f"Created {len(result['created'])} events for session {session_id}")
