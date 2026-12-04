from pathlib import Path

from foxglove.client import Client

token = "<YOUR API TOKEN HERE>"
device_id = "<YOUR DEVICE ID>"

client = Client(token=token)

# Upload bytes
mcap_data = Path("my_mcap_data.mcap").read_bytes()

client.upload_data(
    device_id=device_id,
    filename="test mcap upload",
    data=mcap_data,
    callback=lambda size, progress: print(size, progress),
)

# Streaming upload
with Path("my_mcap_data.mcap").open("rb") as mcap_stream:
    client.upload_data(
        device_id=device_id,
        filename="test mcap upload stream",
        data=mcap_stream,
        callback=lambda size, progress: print(size, progress),
    )

# Upload ROS1 data
ros_data = Path("my_ros1_data.bag").read_bytes()
client.upload_data(
    device_id=device_id,
    filename="test ros upload",
    data=ros_data,
    callback=lambda size, progress: print(size, progress),
)

# Upload to a specific Project
# https://docs.foxglove.dev/docs/projects
project_id = "<YOUR PROJECT ID>"
client.upload_data(
    device_id=device_id,
    filename="test upload to project",
    data=mcap_data,
    callback=lambda size, progress: print(size, progress),
    project_id=project_id,
)

# Upload a simulation run without a device. A new session_key creates a session
# without a device.
client.upload_data(
    filename="sim run 1",
    data=mcap_data,
    project_id=project_id,
    session_key="sim-run-1",
)
sessions = client.get_sessions(project_id=project_id, has_device=False)
