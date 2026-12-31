import asyncio
import json
import logging
from collections.abc import Collection
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Response, WebSocket, status

from ..dispatch import AsyncioLoopDispatcher
from ..events import Subscription
from ..exceptions import JobNotFoundError, JobStateError, QueueStoppedError, UnknownTaskError
from ..execution import JobQueue
from ..jobs import MAX_STORED_INTEGER, Job, JobId, JobOrder, JobQuery, JobState
from .event_stream import JobEventStream
from .input_hiding_route import InputHidingRoute
from .requests import PriorityChange, SubmissionRequest
from .views import JobEventView, JobView, TaskView

LOGGER: logging.Logger = logging.getLogger(__name__)


class JobApi:
    """
    HTTP and WebSocket interface of a ``JobQueue``, as a FastAPI router to include in an application.

    Routes, relative to the prefix the application includes the router at:

    - ``GET /tasks``: registered tasks.
    - ``GET /jobs``: jobs, filtered by ``state`` and ``task`` (both repeatable) and paged by ``limit`` and ``offset``.
    - ``POST /jobs``: queue a job of a submittable task.
    - ``GET /jobs/{job_id}``: one job.
    - ``GET /jobs/{job_id}/result``: result of a succeeded job, as stored JSON.
    - ``POST /jobs/{job_id}/cancel``: cancel a job.
    - ``POST /jobs/{job_id}/retry``: queue a failed or cancelled job of a submittable task again.
    - ``PUT /jobs/{job_id}/priority``: change the priority of a job.
    - ``WS /events``: every later change as a ``JobEventView``, keeping only the latest per job for slow clients;
      connect before listing jobs so no change is missed.

    The router has no authentication of its own: pass the application's to ``FastAPI.include_router`` through its
    ``dependencies``, which also guard the WebSocket. Payloads and results may hold private data, so only tasks named
    as submittable accept jobs from clients.
    """

    def __init__(self, queue: JobQueue, *, submittable_task_names: Collection[str] = ()) -> None:
        """
        Build the routes.

        Parameters
        ----------
        queue : JobQueue
            Queue to expose.
        submittable_task_names : Collection[str], optional
            Tasks that accept jobs from clients; none by default.
        """
        self._queue: JobQueue = queue
        self._submittable_task_names: frozenset[str] = frozenset(submittable_task_names)
        self._router: APIRouter = APIRouter(route_class=InputHidingRoute)
        self._router.add_api_route("/tasks", self.list_tasks, methods=["GET"])
        self._router.add_api_route("/jobs", self.list_jobs, methods=["GET"])
        self._router.add_api_route("/jobs", self.submit, methods=["POST"], status_code=status.HTTP_201_CREATED)
        self._router.add_api_route("/jobs/{job_id}", self.get_job, methods=["GET"])
        self._router.add_api_route(
            "/jobs/{job_id}/result",
            self.get_result,
            methods=["GET"],
            response_class=Response,
            responses={200: {"content": {"application/json": {}}}},
        )
        self._router.add_api_route("/jobs/{job_id}/cancel", self.cancel, methods=["POST"])
        self._router.add_api_route("/jobs/{job_id}/retry", self.retry, methods=["POST"])
        self._router.add_api_route("/jobs/{job_id}/priority", self.set_priority, methods=["PUT"])
        self._router.add_api_websocket_route("/events", self.stream_events)

    @property
    def router(self) -> APIRouter:
        """
        Router to include in a FastAPI application.

        Returns
        -------
        APIRouter
            Router with every route.
        """
        return self._router

    def list_tasks(self) -> list[TaskView]:
        """
        List the registered tasks.

        Returns
        -------
        list[TaskView]
            Tasks by name.
        """
        return [
            TaskView(name=name, is_submittable=name in self._submittable_task_names)
            for name in sorted(self._queue.task_names)
        ]

    def list_jobs(
        self,
        state: Annotated[list[JobState] | None, Query()] = None,
        task: Annotated[list[str] | None, Query()] = None,
        order: JobOrder = JobOrder.OLDEST_FIRST,
        limit: Annotated[int, Query(ge=0, le=10_000)] = 1_000,
        offset: Annotated[int, Query(ge=0, le=MAX_STORED_INTEGER)] = 0,
    ) -> list[JobView]:
        """
        List jobs.

        Parameters
        ----------
        state : list[JobState] | None, optional
            Only jobs in these states; all when absent.
        task : list[str] | None, optional
            Only jobs of these tasks; all when absent.
        order : JobOrder, optional
            Order of the jobs.
        limit : int, optional
            Most jobs to list.
        offset : int, optional
            Jobs to skip.

        Returns
        -------
        list[JobView]
            Matching jobs.
        """
        query: JobQuery = JobQuery(
            states=None if state is None else frozenset(state),
            task_names=None if task is None else frozenset(task),
            order=order,
            limit=limit,
            offset=offset,
        )
        return [JobView.from_job(job) for job in self._queue.list_jobs(query)]

    def submit(self, request: SubmissionRequest) -> JobView:
        """
        Queue a job of a submittable task.

        Parameters
        ----------
        request : SubmissionRequest
            Job to queue.

        Returns
        -------
        JobView
            Queued job.

        Raises
        ------
        HTTPException
            403 if the task does not accept jobs from clients, 422 for a payload it cannot read or a text that cannot
            be stored, 503 once the queue stops.
        """
        self._require_submittable(request.task_name)
        try:
            job: Job = self._queue.submit_encoded(
                request.task_name,
                json.dumps(request.payload, ensure_ascii=False, allow_nan=False),
                priority=request.priority,
                label=request.label,
                is_preemptible=request.is_preemptible,
                delay_seconds=request.delay_seconds,
            )
        except UnknownTaskError as error:
            raise HTTPException(status.HTTP_404_NOT_FOUND, str(error)) from error
        except ValueError as error:
            raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, str(error)) from error
        except QueueStoppedError as error:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, str(error)) from error
        return JobView.from_job(job)

    def get_job(self, job_id: str) -> JobView:
        """
        Read one job.

        Parameters
        ----------
        job_id : str
            Identifier of the job.

        Returns
        -------
        JobView
            The job.

        Raises
        ------
        HTTPException
            404 if no job has the identifier.
        """
        return JobView.from_job(self._find(job_id))

    def get_result(self, job_id: str) -> Response:
        """
        Read the result of a succeeded job.

        Parameters
        ----------
        job_id : str
            Identifier of the job.

        Returns
        -------
        Response
            Stored result as JSON.

        Raises
        ------
        HTTPException
            404 if no job has the identifier, 409 if it has not succeeded.
        """
        job: Job = self._find(job_id)
        if job.state is not JobState.SUCCEEDED or job.result is None:
            raise HTTPException(status.HTTP_409_CONFLICT, f"Job {job_id!r} is {job.state.value}, not succeeded.")
        return Response(content=job.result, media_type="application/json")

    def cancel(self, job_id: str) -> JobView:
        """
        Cancel a job.

        Parameters
        ----------
        job_id : str
            Identifier of the job.

        Returns
        -------
        JobView
            The job after the request.

        Raises
        ------
        HTTPException
            404 if no job has the identifier, 503 once the queue stopped.
        """
        try:
            return JobView.from_job(self._queue.cancel(JobId(job_id)))
        except JobNotFoundError as error:
            raise HTTPException(status.HTTP_404_NOT_FOUND, str(error)) from error
        except QueueStoppedError as error:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, str(error)) from error

    def retry(self, job_id: str) -> JobView:
        """
        Queue a failed or cancelled job again.

        Parameters
        ----------
        job_id : str
            Identifier of the job.

        Returns
        -------
        JobView
            Queued job.

        Raises
        ------
        HTTPException
            403 if the task does not accept jobs from clients, 404 if no job has the identifier, 409 if it has neither
            failed nor been cancelled, 503 once the queue stops.
        """
        self._require_submittable(self._find(job_id).task_name)
        try:
            return JobView.from_job(self._queue.retry(JobId(job_id)))
        except JobNotFoundError as error:
            raise HTTPException(status.HTTP_404_NOT_FOUND, str(error)) from error
        except JobStateError as error:
            raise HTTPException(status.HTTP_409_CONFLICT, str(error)) from error
        except QueueStoppedError as error:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, str(error)) from error

    def set_priority(self, job_id: str, change: PriorityChange) -> JobView:
        """
        Change the priority of a job.

        Parameters
        ----------
        job_id : str
            Identifier of the job.
        change : PriorityChange
            New priority.

        Returns
        -------
        JobView
            Changed job.

        Raises
        ------
        HTTPException
            404 if no job has the identifier, 409 if it has finished, 503 once the queue stopped.
        """
        try:
            return JobView.from_job(self._queue.set_priority(JobId(job_id), change.priority))
        except JobNotFoundError as error:
            raise HTTPException(status.HTTP_404_NOT_FOUND, str(error)) from error
        except JobStateError as error:
            raise HTTPException(status.HTTP_409_CONFLICT, str(error)) from error
        except QueueStoppedError as error:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, str(error)) from error

    async def stream_events(self, websocket: WebSocket) -> None:
        """
        Send every later change of every job until the client disconnects.

        Parameters
        ----------
        websocket : WebSocket
            Connection to the client.
        """
        stream: JobEventStream = JobEventStream()
        # Before accepting, as the client relies on receiving every change from then on.
        subscription: Subscription = self._queue.subscribe(
            stream.push, AsyncioLoopDispatcher(asyncio.get_running_loop())
        )
        try:
            await websocket.accept()
            sender: asyncio.Task[None] = asyncio.create_task(self._send_events(websocket, stream))
            receiver: asyncio.Task[None] = asyncio.create_task(self._wait_for_disconnect(websocket))
            try:
                done, _ = await asyncio.wait({sender, receiver}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                sender.cancel()
                receiver.cancel()
        finally:
            subscription.close()
        for task in done:
            if not task.cancelled() and (error := task.exception()) is not None:
                LOGGER.debug("The event WebSocket closed with an error.", exc_info=error)

    def _require_submittable(self, task_name: str) -> None:
        if task_name not in self._submittable_task_names:
            raise HTTPException(status.HTTP_403_FORBIDDEN, f"The task {task_name!r} is not submittable.")

    def _find(self, job_id: str) -> Job:
        try:
            return self._queue.get(JobId(job_id))
        except JobNotFoundError as error:
            raise HTTPException(status.HTTP_404_NOT_FOUND, str(error)) from error

    @staticmethod
    async def _send_events(websocket: WebSocket, stream: JobEventStream) -> None:
        while True:
            for event in await stream.next_batch():
                await websocket.send_text(JobEventView.from_event(event).model_dump_json())

    @staticmethod
    async def _wait_for_disconnect(websocket: WebSocket) -> None:
        while (await websocket.receive())["type"] != "websocket.disconnect":
            pass
