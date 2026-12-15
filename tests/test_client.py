import base64
from datetime import datetime

import pytest
import responses
from faker import Faker
from responses.matchers import query_param_matcher
from foxglove.client import Client
from foxglove.client.api import camelize
from requests.exceptions import RequestException

from .api_url import api_url

fake = Faker()


@pytest.mark.parametrize("status", [403, 503])
@responses.activate
def test_error_reason(status):
    reason = fake.text()
    responses.add(
        responses.GET,
        api_url("/v1/data/coverage"),
        status=status,
        json={"error": reason},
    )
    client = Client("test")
    with pytest.raises(RequestException) as exception:
        client.get_coverage(start=datetime.now(), end=datetime.now())
    assert exception.value.response.reason == reason


@responses.activate
def test_get_coverage():
    device_id = fake.uuid4()
    device_name = fake.name()
    responses.add(
        responses.GET,
        api_url("/v1/data/coverage"),
        json=[
            {
                "deviceId": device_id,
                "device": {"id": device_id, "name": device_name},
                "start": datetime.now().isoformat(),
                "end": datetime.now().isoformat(),
            }
        ],
    )
    client = Client("test")
    coverage_response = client.get_coverage(start=datetime.now(), end=datetime.now())
    assert len(coverage_response) == 1
    assert coverage_response[0]["device_id"] == device_id
    assert coverage_response[0]["device"] == {"id": device_id, "name": device_name}


@responses.activate
def test_get_topics():
    responses.add(
        responses.GET,
        api_url("/v1/data/topics"),
        json=[
            {
                "topic": "/topic",
                "version": "1",
                "encoding": "ros1",
                "schemaEncoding": "ros1msg",
                "schemaName": "std_msgs/String",
            }
        ],
    )
    client = Client("test")
    topics_response = client.get_topics(
        device_id="device", start=datetime.now(), end=datetime.now()
    )
    assert len(topics_response) == 1
    assert topics_response[0]["topic"] == "/topic"


@responses.activate
def test_get_topics_by_recording_without_time_range():
    responses.add(
        responses.GET,
        api_url("/v1/data/topics"),
        match=[
            query_param_matcher(
                {
                    "recordingKey": "run.mcap",
                    "includeSchemas": "false",
                    "sortBy": "topic",
                    "sortOrder": "desc",
                }
            )
        ],
        json=[],
    )
    assert (
        Client("test").get_topics(
            recording_key="run.mcap", sort_by="topic", sort_order="desc"
        )
        == []
    )


@responses.activate
def test_get_topics_by_session_without_time_range_or_schema():
    responses.add(
        responses.GET,
        api_url("/v1/data/topics"),
        match=[query_param_matcher({"sessionId": "ses_1", "includeSchemas": "true"})],
        json=[
            {
                "topic": "/a",
                "version": "1",
                "encoding": "json",
                "schemaEncoding": "jsonschema",
                "schemaName": "A",
                "schema": base64.b64encode(b"{}").decode(),
            },
            {
                "topic": "/b",
                "version": "1",
                "encoding": "json",
                "schemaEncoding": "jsonschema",
                "schemaName": "B",
            },
        ],
    )
    topics = Client("test").get_topics(session_id="ses_1", include_schemas=True)
    assert topics[0]["schema"] == b"{}"
    assert topics[1]["schema"] is None


@responses.activate
def test_get_topics_for_a_project_without_time_range():
    # The API needs a time range only when filtering by device.
    responses.add(
        responses.GET,
        api_url("/v1/data/topics"),
        match=[query_param_matcher({"projectId": "prj_1", "includeSchemas": "false"})],
        json=[],
    )
    assert Client("test").get_topics(project_id="prj_1") == []


def test_camelize():
    assert camelize("a_field_name") == "aFieldName"
    assert camelize("aFieldName") == "aFieldName"
    assert camelize(None) is None
