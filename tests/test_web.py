from collections.abc import Iterator

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from python_queue import JobEventKind, JobQueue, JobState, MemoryJobStore
from python_queue.web import JobApi
from python_queue.web.views import JobEventView

from .support import StepTask, wait_until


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
