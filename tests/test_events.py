import time
import datetime

import pytest
import requests
import responses
from faker import Faker
from foxglove.client import Client
from responses.matchers import json_params_matcher, query_param_matcher

from .api_url import api_url

fake = Faker()


@pytest.mark.parametrize("with_name", [False, True])
@responses.activate
def test_create_event(with_name):
    id = fake.uuid4()
    device_id = fake.uuid4()
    device_name = fake.name()
    target = {"device_id": device_id}
    expected = {"deviceId": device_id}
    if with_name:
        target["device_name"] = device_name
        expected["deviceName"] = device_name
    start = datetime.datetime.now().astimezone()
    end = start + datetime.timedelta(seconds=10)
    now = datetime.datetime.now().astimezone()
    responses.add(
        responses.POST,
        api_url("/v1/events"),
        match=[
            json_params_matcher(
                {
                    **expected,
                    "start": start.astimezone().isoformat(),
                    "end": end.astimezone().isoformat(),
                    "metadata": {},
                },
            )
        ],
        json={
            "id": id,
            "deviceId": device_id,
            "device": {"id": device_id, "name": device_name},
            "start": start.astimezone().isoformat(),
            "end": end.astimezone().isoformat(),
            "createdAt": now.astimezone().isoformat(),
            "updatedAt": now.astimezone().isoformat(),
            "metadata": {},
        },
    )
    client = Client("test")
    event = client.create_event(**target, start=start, end=end)
    assert event["start"] == start
    assert event["device_id"] == device_id
    assert event["device"] == {"id": device_id, "name": device_name}
    assert event["end"] == end
    assert event["id"] == id
    assert event["created_at"] == now
    assert event["updated_at"] == now
    assert event["metadata"] == {}


@responses.activate
def test_create_event_with_device_name_and_project_id():
    id = fake.uuid4()
    device_id = fake.uuid4()
    device_name = fake.name()
    project_id = "prj_123"
    start = datetime.datetime.now().astimezone()
    end = start + datetime.timedelta(seconds=10)
    now = datetime.datetime.now().astimezone()
    responses.add(
        responses.POST,
        api_url("/v1/events"),
        match=[
            json_params_matcher(
                {
                    "deviceName": device_name,
                    "projectId": project_id,
                    "start": start.astimezone().isoformat(),
                    "end": end.astimezone().isoformat(),
                    "metadata": {},
                },
            )
        ],
        json={
            "id": id,
            "deviceId": device_id,
            "device": {"id": device_id, "name": device_name},
            "start": start.astimezone().isoformat(),
            "end": end.astimezone().isoformat(),
            "createdAt": now.astimezone().isoformat(),
            "updatedAt": now.astimezone().isoformat(),
            "metadata": {},
        },
    )
    client = Client("test")
    event = client.create_event(
        device_name=device_name, project_id=project_id, start=start, end=end
    )
    assert event["start"] == start
    assert event["device_id"] == device_id
    assert event["device"] == {"id": device_id, "name": device_name}
    assert event["end"] == end
    assert event["id"] == id
    assert event["created_at"] == now
    assert event["updated_at"] == now
    assert event["metadata"] == {}


@responses.activate
def test_create_event_with_properties():
    id = fake.uuid4()
    device_id = fake.uuid4()
    device_name = fake.name()
    start = datetime.datetime.now().astimezone()
    end = start + datetime.timedelta(seconds=10)
    now = datetime.datetime.now().astimezone()
    event_type_id = "evtt_123"
    responses.add(
        responses.POST,
        api_url("/v1/events"),
        match=[
            json_params_matcher(
                {
                    "deviceId": device_id,
                    "start": start.astimezone().isoformat(),
                    "end": end.astimezone().isoformat(),
                    "metadata": {},
                    "eventTypeId": event_type_id,
                    "properties": {"key": "value"},
                },
            )
        ],
        json={
            "id": id,
            "deviceId": device_id,
            "device": {"id": device_id, "name": device_name},
            "start": start.astimezone().isoformat(),
            "end": end.astimezone().isoformat(),
            "metadata": {},
            "properties": {"key": "value"},
            "eventTypeId": event_type_id,
            "createdAt": now.astimezone().isoformat(),
            "updatedAt": now.astimezone().isoformat(),
            "eventTypeId": event_type_id,
        },
    )
    client = Client("test")
    event = client.create_event(
        device_id=device_id,
        start=start,
        end=end,
        properties={"key": "value"},
        event_type_id=event_type_id,
    )
    assert event["start"] == start
    assert event["device_id"] == device_id
    assert event["device"] == {"id": device_id, "name": device_name}
    assert event["end"] == end
    assert event["id"] == id
    assert event["metadata"] == {}
    assert event["created_at"] == now
    assert event["updated_at"] == now
    assert event["properties"] == {"key": "value"}
    assert event["event_type_id"] == event_type_id


@responses.activate
def test_delete_event():
    id = fake.uuid4()
    responses.add(responses.DELETE, api_url(f"/v1/events/{id}"), json={"id": id})
    client = Client("test")
    try:
        client.delete_event(event_id=id)
    except:
        assert False


@responses.activate
def test_update_event():
    event_id = fake.uuid4()
    device_id = fake.uuid4()
    device_name = fake.name()
    start = datetime.datetime.now().astimezone()
    end = start + datetime.timedelta(seconds=20)
    updated_at = datetime.datetime.now().astimezone()
    created_at = updated_at - datetime.timedelta(minutes=2)
    properties = {"key": "value", "number": 42, "to_remove": None}
    # does not contain the removed property
    new_properties = {"key": "value", "number": 42}
    event_type_id = "evtt_789"
    responses.add(
        responses.PATCH,
        api_url(f"/v1/events/{event_id}"),
        match=[
            json_params_matcher(
                {
                    "start": start.astimezone().isoformat(),
                    "end": end.astimezone().isoformat(),
                    "properties": properties,
                    "eventTypeId": event_type_id,
                },
            )
        ],
        json={
            "id": event_id,
            "deviceId": device_id,
            "device": {"id": device_id, "name": device_name},
            "start": start.astimezone().isoformat(),
            "end": end.astimezone().isoformat(),
            "createdAt": created_at.astimezone().isoformat(),
            "updatedAt": updated_at.astimezone().isoformat(),
            "metadata": {},
            "properties": new_properties,
            "eventTypeId": event_type_id,
        },
    )
    client = Client("test")
    event = client.update_event(
        event_id=event_id,
        start=start,
        end=end,
        properties=properties,
        event_type_id=event_type_id,
    )
    assert event["id"] == event_id
    assert event["start"] == start
    assert event["end"] == end
    assert event["metadata"] == {}
    assert event["properties"] == new_properties
    assert event["event_type_id"] == event_type_id
    assert event["created_at"] == created_at
    assert event["updated_at"] == updated_at


@responses.activate
def test_get_events():
    device_id = "my_device_id"
    device_name = "device_name"
    start = datetime.datetime.now().astimezone()
    end = start + datetime.timedelta(seconds=10)
    now = datetime.datetime.now().astimezone()
    project_id = "prj_123"
    responses.add(
        responses.GET,
        api_url(f"/v1/events?deviceId={device_id}&projectId={project_id}"),
        json=[
            {
                "id": "1",
                "deviceId": device_id,
                "device": {
                    "id": device_id,
                    "name": device_name,
                },
                "metadata": {},
                "start": start.astimezone().isoformat(),
                "end": end.astimezone().isoformat(),
                "createdAt": now.astimezone().isoformat(),
                "updatedAt": now.astimezone().isoformat(),
                "projectId": project_id,
            }
        ],
    )
    client = Client("test")
    [event] = client.get_events(device_id=device_id, project_id=project_id)
    assert event["id"] == "1"
    assert event["device_id"] == device_id
    assert event["device"] == {"id": device_id, "name": device_name}
    assert event["start"] == start
    assert event["end"] == end
    assert event["created_at"] == now
    assert event["updated_at"] == now
    assert event["metadata"] == {}
    assert event["properties"] is None
    assert event["event_type_id"] is None

    responses.add(
        responses.GET,
        api_url(f"/v1/events?deviceName={device_name}&projectId={project_id}"),
        json=[
            {
                "id": "2",
                "deviceId": device_id,
                "device": {
                    "id": device_id,
                    "name": device_name,
                },
                "metadata": {},
                "properties": {"key": "value"},
                "eventTypeId": "evtt_123",
                "start": start.astimezone().isoformat(),
                "end": end.astimezone().isoformat(),
                "createdAt": now.astimezone().isoformat(),
                "updatedAt": now.astimezone().isoformat(),
                "projectId": project_id,
            }
        ],
    )
    client = Client("test")
    [event] = client.get_events(device_name=device_name, project_id=project_id)
    assert event["id"] == "2"
    assert event["device_id"] == device_id
    assert event["device"] == {"id": device_id, "name": device_name}
    assert event["start"] == start
    assert event["end"] == end
    assert event["created_at"] == now
    assert event["updated_at"] == now
    assert event["metadata"] == {}
    assert event["properties"] == {"key": "value"}
    assert event["event_type_id"] == "evtt_123"


@responses.activate
def test_get_event():
    start = datetime.datetime.now().astimezone()
    end = start + datetime.timedelta(seconds=10)
    now = datetime.datetime.now().astimezone()
    responses.add(
        responses.GET,
        api_url("/v1/events/evt_1"),
        json={
            "id": "evt_1",
            "metadata": {"key": "value"},
            "start": start.isoformat(),
            "end": end.isoformat(),
            "createdAt": now.isoformat(),
            "updatedAt": now.isoformat(),
        },
    )
    event = Client("test").get_event(event_id="evt_1")
    assert event["id"] == "evt_1"
    assert event["device_id"] is None
    assert event["device"] is None
    assert event["start"] == start
    assert event["end"] == end
    assert event["metadata"] == {"key": "value"}


@responses.activate
def test_get_events_with_filters():
    created_after = datetime.datetime.now().astimezone()
    updated_after = created_after + datetime.timedelta(seconds=5)
    responses.add(
        responses.GET,
        api_url("/v1/events"),
        match=[
            query_param_matcher(
                {
                    "eventId": "evt_1",
                    "createdAfter": created_after.isoformat(),
                    "updatedAfter": updated_after.isoformat(),
                    "query": "key:value",
                    "queryFields": "metadata,properties",
                }
            )
        ],
        json=[],
    )
    events = Client("test").get_events(
        event_id="evt_1",
        created_after=created_after,
        updated_after=updated_after,
        query="key:value",
        query_fields=["metadata", "properties"],
    )
    assert events == []


def resource_event(**target):
    now = "2026-01-01T00:00:00Z"
    return dict(
        id="evt_1",
        start=now,
        end=now,
        createdAt=now,
        updatedAt=now,
        metadata={},
        **target,
    )


@responses.activate
def test_session_event_moves_to_recording():
    client = Client("test")
    start = datetime.datetime.now().astimezone()
    session = {"id": "ses_1", "key": "run-42"}
    recording = {"id": "rec_1", "path": "front.mcap", "key": None}
    responses.post(
        api_url("/v1/events"),
        match=[
            json_params_matcher(
                {
                    "projectId": "prj_1",
                    "sessionKey": "run-42",
                    "start": start.isoformat(),
                    "end": start.isoformat(),
                    "metadata": {},
                }
            )
        ],
        json=resource_event(sessionId="ses_1", session=session),
    )
    event = client.create_event(
        project_id="prj_1", session_key="run-42", start=start, end=None
    )
    assert event["device"] is None
    assert event["session"] == session
    assert event["session_id"] == "ses_1"

    moved = resource_event(recordingId="rec_1", recording=recording)
    responses.patch(
        api_url("/v1/events/evt_1"),
        match=[json_params_matcher({"recordingKey": "front"})],
        json=moved,
    )
    event = client.update_event(event_id=event["id"], recording_key="front")
    assert event["recording"] == recording
    assert event["recording_id"] == "rec_1"
    assert event["session"] is None
    responses.get(
        api_url("/v1/events"),
        match=[query_param_matcher({"recordingId": "rec_1"})],
        json=[moved],
    )
    assert client.get_events(recording_id="rec_1") == [event]
    responses.get(
        api_url("/v1/events"),
        match=[
            query_param_matcher(
                {"recordingId": "rec_1,rec_2", "resourceType": "recording,device"}
            )
        ],
        json=[moved],
    )
    assert client.get_events(
        recording_id=["rec_1", "rec_2"], resource_type=["recording", "device"]
    ) == [event]
    responses.get(
        api_url("/v1/events"),
        match=[query_param_matcher({"sessionId": "ses_1", "resourceType": "session"})],
        json=[],
    )
    assert client.get_events(session_id="ses_1", resource_type="session") == []


@responses.activate
def test_invalid_event_filters():
    client = Client("test")
    with pytest.raises(ValueError, match="50"):
        client.get_events(recording_id=[f"rec_{i}" for i in range(51)])
    with pytest.raises(ValueError, match="resource type"):
        client.get_events(resource_type=[])


@responses.activate
def test_batch_events():
    start = datetime.datetime.now().astimezone()
    created = resource_event(deviceId="dev_1")
    moved = dict(resource_event(recordingId="rec_1"), id="evt_2")
    responses.post(
        api_url("/v1/events/batch"),
        match=[
            json_params_matcher(
                {
                    "projectId": "prj_1",
                    "create": [
                        {
                            "deviceName": "robot",
                            "start": start.isoformat(),
                            "end": start.isoformat(),
                            "metadata": {"test_id": "42"},
                        }
                    ],
                    "update": [
                        {
                            "id": "evt_2",
                            "recordingKey": "front",
                            "properties": {"old_label": None},
                        }
                    ],
                    "delete": [{"id": "evt_5"}, {"id": "evt_4"}, {"id": "evt_3"}],
                }
            )
        ],
        json={
            "created": [created],
            "updated": [moved],
            "deleted": [{"id": "evt_5"}, {"id": "evt_3"}],
        },
    )
    result = Client("test").batch_events(
        project_id="prj_1",
        create=[
            {"device_name": "robot", "start": start, "metadata": {"test_id": "42"}}
        ],
        update=[
            {
                "event_id": "evt_2",
                "recording_key": "front",
                "properties": {"old_label": None},
            }
        ],
        delete=["evt_5", "evt_4", "evt_3"],
    )
    assert result["created"][0]["device_id"] == "dev_1"
    assert isinstance(result["created"][0]["start"], datetime.datetime)
    assert result["updated"][0]["recording_id"] == "rec_1"
    assert result["deleted"] == ["evt_5", "evt_3"]


@responses.activate
def test_batch_events_delete_only():
    ids = [f"evt_{i}" for i in range(50)]
    deleted = [{"id": event_id} for event_id in ids]
    responses.post(
        api_url("/v1/events/batch"),
        match=[json_params_matcher({"projectId": "prj_1", "delete": deleted})],
        json={"created": [], "updated": [], "deleted": deleted},
    )
    assert Client("test").batch_events(project_id="prj_1", delete=ids)["deleted"] == ids


@responses.activate
def test_batch_events_missing_permission_does_not_retry():
    responses.post(api_url("/v1/events/batch"), status=403, json={"error": "Forbidden"})
    with pytest.raises(requests.HTTPError, match="Forbidden"):
        Client("test").batch_events(
            project_id="prj_1",
            update=[{"event_id": "evt_1", "device_id": "dev_2"}],
            delete=["evt_2"],
        )
    assert len(responses.calls) == 1


@responses.activate
def test_invalid_event_mutations():
    client = Client("test")
    with pytest.raises(RuntimeError):
        client.create_event(start=datetime.datetime.now(), end=None)
    with pytest.raises(ValueError, match="selector"):
        client.update_event(event_id="evt_1", device_id="dev_1", session_id="ses_1")
    with pytest.raises(ValueError, match="50"):
        client.batch_events(project_id="prj_1")
    with pytest.raises(ValueError, match="50"):
        client.batch_events(
            project_id="prj_1", delete=["evt_1"] * 50, update=[{"event_id": "evt_2"}]
        )
    with pytest.raises(ValueError, match="once"):
        client.batch_events(
            project_id="prj_1", delete=["evt_1"], update=[{"event_id": "evt_1"}]
        )
    assert not responses.calls
