import datetime
from urllib.parse import quote

import arrow
import pytest
import responses
from faker import Faker
from foxglove.client import Client
from responses.matchers import (
    json_params_matcher,
    query_param_matcher,
    query_string_matcher,
)

from .api_url import api_url

fake = Faker()

NOW = datetime.datetime.now().astimezone()


def _make_session_json(
    *,
    session_id=None,
    project_id=None,
    device_id=None,
    device_name=None,
    key=None,
    recording_ids=None,
    properties=None,
):
    session_id = session_id or fake.uuid4()
    project_id = project_id or fake.uuid4()
    device_id = device_id or fake.uuid4()
    device_name = device_name or fake.name()
    key = key or fake.slug()
    return {
        "id": session_id,
        "projectId": project_id,
        "device": {"id": device_id, "name": device_name},
        "key": key,
        "createdAt": NOW.isoformat(),
        "updatedAt": NOW.isoformat(),
        "recordings": [{"id": rid} for rid in (recording_ids or [])],
        "properties": properties,
    }


@responses.activate
def test_get_sessions():
    project_id = fake.uuid4()
    s1 = _make_session_json()
    s2 = _make_session_json()
    responses.add(
        responses.GET,
        api_url("/v1/sessions"),
        match=[
            query_string_matcher(f"projectId={project_id}"),
        ],
        json=[s1, s2],
    )
    client = Client("test")
    result = client.get_sessions(project_id=project_id)
    assert len(result) == 2
    assert result[0]["id"] == s1["id"]
    assert result[0]["project_id"] == s1["projectId"]
    assert result[0]["device"] == s1["device"]
    assert result[0]["key"] == s1["key"]
    assert result[0]["created_at"] == arrow.get(s1["createdAt"]).datetime
    assert result[0]["updated_at"] == arrow.get(s1["updatedAt"]).datetime
    assert result[0]["recordings"] == s1["recordings"]
    assert result[0]["properties"] == s1["properties"]


@pytest.mark.parametrize("has_recordings, expected", [(True, "true"), (False, "false")])
@responses.activate
def test_get_sessions_by_creation_time_and_recordings(has_recordings, expected):
    earlier = NOW - datetime.timedelta(hours=1)
    responses.get(
        api_url("/v1/sessions"),
        match=[
            query_param_matcher(
                {
                    "createdAfter": earlier.isoformat(),
                    "createdBefore": NOW.isoformat(),
                    "hasRecordings": expected,
                }
            )
        ],
        json=[],
    )
    assert (
        Client("test").get_sessions(
            created_after=earlier, created_before=NOW, has_recordings=has_recordings
        )
        == []
    )


@responses.activate
def test_get_sessions_query_and_recording_summary():
    s1 = {
        **_make_session_json(recording_ids=["rec_1", "rec_2"]),
        "recordingCount": 2,
        "recordingStart": NOW.isoformat(),
        "recordingEnd": NOW.isoformat(),
    }
    s2 = {**_make_session_json(), "recordingCount": 0}
    responses.add(
        responses.GET,
        api_url("/v1/sessions"),
        match=[query_string_matcher("query=robot%3Aalpha")],
        json=[s1, s2],
    )
    result = Client("test").get_sessions(query="robot:alpha")
    assert result[0]["recording_count"] == 2
    assert result[0]["recording_start"] == NOW
    assert result[0]["recording_end"] == NOW
    assert result[1]["recording_count"] == 0
    assert result[1]["recording_start"] is None
    assert result[1]["recording_end"] is None


@responses.activate
def test_get_session():
    session_id = fake.uuid4()
    project_id = fake.uuid4()
    s = _make_session_json(session_id=session_id, project_id=project_id)
    responses.add(
        responses.GET,
        api_url(f"/v1/sessions/{session_id}"),
        match=[
            query_string_matcher(f"projectId={project_id}"),
        ],
        json=s,
    )
    client = Client("test")
    result = client.get_session(session_id=session_id, project_id=project_id)
    assert result["id"] == session_id
    assert result["project_id"] == project_id


@responses.activate
def test_get_session_by_key():
    session_key = fake.slug()
    project_id = fake.uuid4()
    s = _make_session_json(key=session_key, project_id=project_id)
    responses.add(
        responses.GET,
        api_url(f"/v1/sessions/{session_key}"),
        match=[
            query_string_matcher(f"projectId={project_id}"),
        ],
        json=s,
    )
    client = Client("test")
    result = client.get_session(session_key=session_key, project_id=project_id)
    assert result["key"] == session_key
    assert result["project_id"] == project_id


@responses.activate
def test_get_session_by_key_quotes_path():
    session_key = "session / key"
    project_id = fake.uuid4()
    s = _make_session_json(key=session_key, project_id=project_id)
    responses.add(
        responses.GET,
        api_url(f"/v1/sessions/{quote(session_key, safe='')}"),
        match=[
            query_string_matcher(f"projectId={project_id}"),
        ],
        json=s,
    )
    client = Client("test")
    result = client.get_session(session_key=session_key, project_id=project_id)
    assert result["key"] == session_key
    assert result["project_id"] == project_id


@pytest.mark.parametrize("with_manifest", [False, True])
@responses.activate
def test_create_session(with_manifest):
    device_id = fake.uuid4()
    key = "test-session"
    props = {"vehicle": "truck", "active": True, "distance": 42.5}
    s = _make_session_json(device_id=device_id, key=key, properties=props)
    body = {"deviceId": device_id, "key": key, "properties": props}
    options = {}
    if with_manifest:
        options["manifest"] = [
            {"filename": "run.mcap"},
            {"recording_key": "run/rear"},
        ]
        body["manifest"] = {
            "items": [{"filename": "run.mcap"}, {"recordingKey": "run/rear"}]
        }
    responses.add(
        responses.POST,
        api_url("/v1/sessions"),
        match=[json_params_matcher(body)],
        json=s,
    )
    client = Client("test")
    result = client.create_session(
        device_id=device_id, key=key, properties=props, **options
    )
    assert result["key"] == key
    assert result["properties"] == props


@responses.activate
def test_create_session_without_a_device():
    project_id = fake.uuid4()
    s = {**_make_session_json(project_id=project_id), "device": None}
    responses.add(
        responses.POST,
        api_url("/v1/sessions"),
        match=[json_params_matcher({"projectId": project_id})],
        json=s,
    )
    result = Client("test").create_session(project_id=project_id)
    assert result["project_id"] == project_id
    assert result["device"] is None


@responses.activate
def test_get_sessions_without_a_device():
    s = _make_session_json()
    del s["device"]
    responses.add(
        responses.GET,
        api_url("/v1/sessions"),
        match=[query_string_matcher("deviceId=")],
        json=[s],
    )
    result = Client("test").get_sessions(device_id="")
    assert result[0]["device"] is None


@responses.activate
def test_update_session():
    session_id = fake.uuid4()
    project_id = fake.uuid4()
    add_ids = [fake.uuid4()]
    props = {"vehicle": "truck", "active": True, "distance": 42.5}
    s = _make_session_json(
        session_id=session_id,
        project_id=project_id,
        recording_ids=add_ids,
        properties=props,
    )
    responses.add(
        responses.PATCH,
        api_url(f"/v1/sessions/{session_id}"),
        match=[
            query_string_matcher(f"projectId={project_id}"),
            json_params_matcher({"addRecordingIds": add_ids, "properties": props}),
        ],
        json=s,
    )
    client = Client("test")
    result = client.update_session(
        session_id=session_id,
        project_id=project_id,
        add_recording_ids=add_ids,
        properties=props,
    )
    assert result["id"] == session_id
    assert result["properties"] == props


@responses.activate
def test_update_session_key():
    session_id = fake.uuid4()
    project_id = fake.uuid4()
    new_key = "renamed-session"
    s = _make_session_json(
        session_id=session_id,
        project_id=project_id,
        key=new_key,
    )
    responses.add(
        responses.PATCH,
        api_url(f"/v1/sessions/{session_id}"),
        match=[
            query_string_matcher(f"projectId={project_id}"),
            json_params_matcher({"key": new_key}),
        ],
        json=s,
    )
    client = Client("test")
    result = client.update_session(
        session_id=session_id,
        project_id=project_id,
        new_key=new_key,
    )
    assert result["id"] == session_id
    assert result["key"] == new_key


@responses.activate
def test_update_session_key_by_existing_key():
    session_key = "old-session"
    new_key = "new-session"
    project_id = fake.uuid4()
    s = _make_session_json(key=new_key, project_id=project_id)
    responses.add(
        responses.PATCH,
        api_url(f"/v1/sessions/{session_key}"),
        match=[
            query_string_matcher(f"projectId={project_id}"),
            json_params_matcher({"key": new_key}),
        ],
        json=s,
    )
    client = Client("test")
    result = client.update_session(
        session_key=session_key,
        project_id=project_id,
        new_key=new_key,
    )
    assert result["key"] == new_key


@responses.activate
def test_update_session_clears_key_and_property_without_project():
    session_id = fake.uuid4()
    s = {**_make_session_json(session_id=session_id), "key": None}
    responses.add(
        responses.PATCH,
        api_url(f"/v1/sessions/{session_id}"),
        match=[
            query_string_matcher(""),
            json_params_matcher({"key": None, "properties": {"vehicle": None}}),
        ],
        json=s,
    )
    client = Client("test")
    result = client.update_session(
        session_id=session_id,
        new_key=None,
        properties={"vehicle": None},
    )
    assert result["id"] == session_id
    assert result["key"] is None


@responses.activate
def test_get_and_delete_session_without_project():
    session_id = fake.uuid4()
    s = _make_session_json(session_id=session_id)
    responses.add(
        responses.GET,
        api_url(f"/v1/sessions/{session_id}"),
        match=[query_string_matcher("")],
        json=s,
    )
    responses.add(
        responses.DELETE,
        api_url(f"/v1/sessions/{session_id}"),
        match=[query_string_matcher("")],
        json={"id": session_id},
    )
    client = Client("test")
    assert client.get_session(session_id=session_id)["id"] == session_id
    assert client.delete_session(session_id=session_id)["id"] == session_id


@responses.activate
def test_delete_session():
    session_id = fake.uuid4()
    project_id = fake.uuid4()
    responses.add(
        responses.DELETE,
        api_url(f"/v1/sessions/{session_id}"),
        match=[
            query_string_matcher(f"projectId={project_id}"),
        ],
        json={"id": session_id},
    )
    client = Client("test")
    result = client.delete_session(session_id=session_id, project_id=project_id)
    assert result["id"] == session_id


@responses.activate
def test_get_session_manifest_by_key():
    project_id = "prj_123"
    revision = fake.uuid4()
    responses.add(
        responses.GET,
        api_url("/v1/sessions/field%2Frun/manifest"),
        match=[query_string_matcher(f"projectId={project_id}")],
        json={
            "revision": revision,
            "items": [
                {"filename": "front.mcap", "status": "awaiting"},
                {
                    "recordingKey": "run/rear",
                    "status": "complete",
                    "recordingId": "rec_123",
                },
            ],
        },
    )
    assert Client("test").get_session_manifest(
        session_key="field/run", project_id=project_id
    ) == {
        "revision": revision,
        "items": [
            {"filename": "front.mcap", "status": "awaiting", "recording_id": None},
            {
                "recording_key": "run/rear",
                "status": "complete",
                "recording_id": "rec_123",
            },
        ],
    }


@pytest.mark.parametrize("previous_revision", [None, fake.uuid4()])
@responses.activate
def test_set_session_manifest(previous_revision):
    revision = fake.uuid4()
    responses.add(
        responses.PUT,
        api_url("/v1/sessions/ses_123/manifest"),
        match=[
            query_string_matcher(""),
            json_params_matcher(
                {
                    "items": [{"recordingKey": "run/rear"}],
                    "previousRevision": previous_revision,
                }
            ),
        ],
        json={
            "revision": revision,
            "items": [{"recordingKey": "run/rear", "status": "pending"}],
        },
    )
    assert Client("test").set_session_manifest(
        session_id="ses_123",
        items=[{"recording_key": "run/rear"}],
        previous_revision=previous_revision,
    ) == {
        "revision": revision,
        "items": [
            {"recording_key": "run/rear", "status": "pending", "recording_id": None}
        ],
    }


@responses.activate
def test_delete_session_manifest():
    revision = fake.uuid4()
    project_id = "prj_123"
    responses.add(
        responses.DELETE,
        api_url("/v1/sessions/ses_123/manifest"),
        match=[
            query_string_matcher(f"projectId={project_id}&previousRevision={revision}")
        ],
        status=204,
    )
    assert (
        Client("test").delete_session_manifest(
            session_id="ses_123", project_id=project_id, previous_revision=revision
        )
        is None
    )
