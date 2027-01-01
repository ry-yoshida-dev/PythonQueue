from collections.abc import Iterator

import pytest
from fastapi import Depends, FastAPI
from fastapi.security import HTTPBearer
from fastapi.testclient import TestClient
from starlette.websockets import WebSocket, WebSocketDisconnect

from python_queue import (
    JobContext,
    JobEventKind,
    JobQueue,
    JobState,
    JsonValue,
    MemoryJobStore,
    Serializer,
    StandardJsonSerializer,
    Task,
)
from python_queue.jobs import JobId
from python_queue.web import JobApi
from python_queue.web.views import JobEventView

from .support import CallTask, StepTask, wait_until


class EchoTask(Task[JsonValue, JsonValue, None]):
    """Returns any JSON value."""

    @property
    def name(self) -> str:
        return "echo"

    @property
    def payload_serializer(self) -> Serializer[JsonValue]:
        return StandardJsonSerializer()

    @property
    def result_serializer(self) -> Serializer[JsonValue]:
        return StandardJsonSerializer()

    def run(self, payload: JsonValue, context: JobContext[JsonValue, None]) -> JsonValue:
        return payload


@pytest.fixture
def queue() -> Iterator[JobQueue]:
    job_queue: JobQueue = JobQueue(MemoryJobStore())
    job_queue.register(StepTask())
    job_queue.register(StepTask("private"))
    with job_queue:
        yield job_queue


@pytest.fixture
def client(queue: JobQueue) -> Iterator[TestClient]:
    app: FastAPI = FastAPI()
    app.include_router(JobApi(queue, submittable_task_names={"steps"}).router, prefix="/queue")
    with TestClient(app) as test_client:
        yield test_client


def test_tasks_tell_which_accept_jobs(client: TestClient) -> None:
    assert client.get("/queue/tasks").json() == [
        {"name": "private", "is_submittable": False},
        {"name": "steps", "is_submittable": True},
    ]


def test_a_submitted_job_can_be_followed_and_its_result_read(client: TestClient) -> None:
    response = client.post("/queue/jobs", json={"task_name": "steps", "payload": 2, "label": "two"})
    assert response.status_code == 201
    job_id: str = response.json()["job_id"]
    wait_until(lambda: client.get(f"/queue/jobs/{job_id}").json()["state"] == "succeeded")
    job = client.get(f"/queue/jobs/{job_id}").json()
    assert job["label"] == "two"
    assert job["progress"] == {"completed": 2, "total": 2, "message": ""}
    assert "payload" not in job
    result = client.get(f"/queue/jobs/{job_id}/result")
    assert result.headers["content-type"] == "application/json"
    assert result.json() == 2
    listed = client.get("/queue/jobs", params={"state": ["succeeded"], "task": ["steps"]}).json()
    assert [item["job_id"] for item in listed] == [job_id]


def test_submission_is_refused_for_private_unknown_or_invalid_jobs(client: TestClient) -> None:
    assert client.post("/queue/jobs", json={"task_name": "private", "payload": 1}).status_code == 403
    assert client.post("/queue/jobs", json={"task_name": "steps", "payload": "x"}).status_code == 422
    assert client.post("/queue/jobs", json={"task_name": "steps", "payload": 1, "delay_seconds": -1}).status_code == 422


def test_numbers_out_of_range_are_refused(client: TestClient) -> None:
    for field, value in [("delay_seconds", 1e10), ("delay_seconds", 1e300), ("priority", 2**63)]:
        body: dict[str, str | int | float] = {"task_name": "steps", "payload": 1, field: value}
        assert client.post("/queue/jobs", json=body).status_code == 422
    assert client.put("/queue/jobs/any/priority", json={"priority": 2**63}).status_code == 422
    assert client.get("/queue/jobs", params={"offset": 2**63}).status_code == 422


def test_jobs_can_be_cancelled_and_reprioritized(client: TestClient) -> None:
    job_id: str = client.post("/queue/jobs", json={"task_name": "steps", "payload": 1, "delay_seconds": 60}).json()[
        "job_id"
    ]
    assert client.put(f"/queue/jobs/{job_id}/priority", json={"priority": 7}).json()["priority"] == 7
    assert client.get(f"/queue/jobs/{job_id}/result").status_code == 409
    assert client.post(f"/queue/jobs/{job_id}/cancel").json()["state"] == "cancelled"
    assert client.put(f"/queue/jobs/{job_id}/priority", json={"priority": 1}).status_code == 409
    assert client.get("/queue/jobs/missing").status_code == 404
    assert client.post("/queue/jobs/missing/cancel").status_code == 404


def test_events_stream_the_latest_change_of_each_job(client: TestClient) -> None:
    with client.websocket_connect("/queue/events") as websocket:
        job_id: str = client.post("/queue/jobs", json={"task_name": "steps", "payload": 3}).json()["job_id"]
        events: list[JobEventView] = []
        while not events or events[-1].job.state is not JobState.SUCCEEDED:
            events.append(JobEventView.model_validate_json(websocket.receive_text()))
        assert {event.job.job_id for event in events} == {job_id}
        assert events[-1].kind is JobEventKind.FINISHED


@pytest.mark.parametrize("fields", ['"payload": NaN', '"payload": "\\ud800"', '"payload": [1e999]'])
def test_values_that_cannot_be_stored_are_refused(queue: JobQueue, fields: str) -> None:
    queue.register(EchoTask())
    app: FastAPI = FastAPI()
    app.include_router(JobApi(queue, submittable_task_names={"echo"}).router)
    with TestClient(app) as client:
        response = client.post(
            "/jobs", content=f'{{"task_name": "echo", {fields}}}', headers={"content-type": "application/json"}
        )
    assert response.status_code == 422
    assert queue.list_jobs() == []


def test_undecodable_labels_are_escaped(client: TestClient) -> None:
    response = client.post(
        "/queue/jobs",
        content='{"task_name": "steps", "payload": 1, "label": "\\ud800"}',
        headers={"content-type": "application/json"},
    )
    assert response.status_code == 201
    assert response.json()["label"] == "\\ud800"


def test_cancelled_jobs_of_submittable_tasks_can_be_retried(client: TestClient, queue: JobQueue) -> None:
    job_id: str = client.post("/queue/jobs", json={"task_name": "steps", "payload": 1, "delay_seconds": 60}).json()[
        "job_id"
    ]
    assert client.post(f"/queue/jobs/{job_id}/retry").status_code == 409
    _ = client.post(f"/queue/jobs/{job_id}/cancel")
    assert client.post(f"/queue/jobs/{job_id}/retry").json()["state"] == "queued"
    assert queue.wait_until_idle(5)
    assert client.get(f"/queue/jobs/{job_id}/result").json() == 1
    private: str = queue.submit_encoded("private", "1", delay_seconds=60).job_id
    assert client.post(f"/queue/jobs/{private}/retry").status_code == 403
    assert client.post("/queue/jobs/missing/retry").status_code == 404


def test_dependencies_of_the_application_guard_the_event_websocket(queue: JobQueue) -> None:
    app: FastAPI = FastAPI()
    app.include_router(JobApi(queue).router, dependencies=[Depends(HTTPBearer())])
    with TestClient(app) as client:
        with client.websocket_connect("/events", headers={"Authorization": "Bearer token"}):
            pass
        with pytest.raises(WebSocketDisconnect), client.websocket_connect("/events"):
            pass


def test_changes_while_the_event_websocket_is_accepted_are_sent(
    client: TestClient, queue: JobQueue, monkeypatch: pytest.MonkeyPatch
) -> None:
    job_ids: list[str] = []

    async def accept_then_submit(websocket: WebSocket) -> None:
        await accept(websocket)
        job_ids.append(queue.submit_encoded("steps", "1", delay_seconds=60).job_id)

    accept = WebSocket.accept
    monkeypatch.setattr(WebSocket, "accept", accept_then_submit)
    with client.websocket_connect("/queue/events") as websocket:
        # Sent in any case, so that a missed change fails the test instead of blocking it.
        _ = queue.submit_encoded("steps", "1", delay_seconds=60)
        event: JobEventView = JobEventView.model_validate_json(websocket.receive_text())
    assert [event.job.job_id] == job_ids


@pytest.mark.parametrize("value", ["NaN", "Infinity", '"\\ud800"', '{"\\ud800": NaN}'])
@pytest.mark.parametrize("field", ["priority", "delay_seconds", "is_preemptible"])
def test_invalid_fields_that_json_cannot_express_are_refused(client: TestClient, field: str, value: str) -> None:
    headers: dict[str, str] = {"content-type": "application/json"}
    body: str = f'{{"task_name": "steps", "payload": 1, "{field}": {value}}}'
    response = client.post("/queue/jobs", content=body, headers=headers)
    assert response.status_code == 422
    assert [error["loc"] for error in response.json()["detail"]] == [["body", field]]
    assert "input" not in response.json()["detail"][0]
    if field == "priority":
        response = client.put("/queue/jobs/any/priority", content=f'{{"priority": {value}}}', headers=headers)
        assert response.status_code == 422


def test_undecodable_keys_of_a_refused_payload_are_escaped(client: TestClient) -> None:
    response = client.post(
        "/queue/jobs",
        content='{"task_name": "steps", "payload": {"\\ud800": "\\ud801"}}',
        headers={"content-type": "application/json"},
    )
    assert response.status_code == 422


def test_a_stopped_queue_refuses_changes(client: TestClient, queue: JobQueue) -> None:
    job_id: str = queue.submit_encoded("steps", "1", delay_seconds=60).job_id
    assert queue.stop(5)
    assert client.post(f"/queue/jobs/{job_id}/cancel").status_code == 503
    assert client.put(f"/queue/jobs/{job_id}/priority", json={"priority": 1}).status_code == 503
    assert client.get(f"/queue/jobs/{job_id}").json()["state"] == "queued"


def test_unknown_jobs_are_not_found(client: TestClient) -> None:
    for path in ("", "/result"):
        assert client.get(f"/queue/jobs/unknown{path}").status_code == 404
    for path in ("cancel", "retry"):
        assert client.post(f"/queue/jobs/unknown/{path}").status_code == 404
    assert client.put("/queue/jobs/unknown/priority", json={"priority": 1}).status_code == 404


def test_a_stopped_queue_refuses_new_and_retried_jobs(client: TestClient, queue: JobQueue) -> None:
    job_id: str = queue.submit_encoded("steps", "1", delay_seconds=60).job_id
    _ = queue.cancel(JobId(job_id))
    assert queue.stop(5)
    assert client.post("/queue/jobs", json={"task_name": "steps", "payload": 1}).status_code == 503
    assert client.post(f"/queue/jobs/{job_id}/retry").status_code == 503


def test_changes_that_come_too_late_conflict(client: TestClient, queue: JobQueue) -> None:
    job_id: str = client.post("/queue/jobs", json={"task_name": "steps", "payload": 1}).json()["job_id"]
    assert queue.wait_until_idle(5)
    assert client.put(f"/queue/jobs/{job_id}/priority", json={"priority": 1}).status_code == 409
    assert client.post(f"/queue/jobs/{job_id}/retry").status_code == 409


def test_a_submission_without_options_waits_in_the_middle(client: TestClient) -> None:
    job = client.post("/queue/jobs", json={"task_name": "steps", "payload": 1}).json()
    assert (job["priority"], job["label"], job["failure"]) == (0, "", None)


def test_a_failed_job_tells_its_error_but_no_result(client: TestClient, queue: JobQueue) -> None:
    def fail(payload: int, context: JobContext[int, None]) -> int:
        raise OSError("disk full")

    queue.register(CallTask("failing", fail))
    job_id: str = queue.submit_encoded("failing", "1").job_id
    assert queue.wait_until_idle(5)
    job = client.get(f"/queue/jobs/{job_id}").json()
    assert job["state"] == "failed"
    assert job["failure"]["message"] == "disk full"
    assert job["failure"]["error_type"].endswith("OSError")
    assert client.get(f"/queue/jobs/{job_id}/result").status_code == 409
