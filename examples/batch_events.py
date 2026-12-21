from datetime import datetime, timedelta, timezone

from foxglove.client import Client

client = Client(token="<YOUR API TOKEN>")
start = datetime.now(timezone.utc)
result = client.batch_events(
    project_id="<YOUR PROJECT ID>",
    create=[
        {
            "device_name": "robot-1",
            "start": start,
            "end": start + timedelta(seconds=5),
            "metadata": {"state": "stopped"},
        },
        {
            "device_name": "robot-1",
            "start": start + timedelta(seconds=5),
            "metadata": {"state": "moving"},
        },
    ],
)
for event in result["created"]:
    print(event["id"], event["start"])
