from datetime import datetime, timedelta, timezone

from foxglove.client import Client

token = "<YOUR API TOKEN HERE>"
project_id = "<YOUR PROJECT ID HERE>"
device_id = "<YOUR DEVICE ID>"

client = Client(token=token)

event_time = datetime.now(timezone.utc)
result = client.batch_events(
    project_id=project_id,
    create=[
        {
            "device_id": device_id,
            "start": event_time - timedelta(seconds=5),
            "end": event_time,
            "metadata": {"state": "stopped"},
        },
        {
            "device_id": device_id,
            "start": event_time,
            "metadata": {"state": "moving"},
        },
    ],
)

for event in result["created"]:
    print(event)
