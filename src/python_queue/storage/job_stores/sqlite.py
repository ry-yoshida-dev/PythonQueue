import sqlite3
from collections.abc import Collection, Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from os import PathLike
from typing import ClassVar, Literal

from ...exceptions import JobNotFoundError
from ...jobs import Job, JobDraft, JobFailure, JobId, JobOrder, JobProgress, JobQuery, JobState
from ..job_store import JobStore

_EPOCH: datetime = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND: timedelta = timedelta(microseconds=1)

_COLUMNS: str = (
    "sequence, job_id, task_name, payload, label, state, priority, is_preemptible, failure_count, created_at, "
    + "available_at, started_at, finished_at, progress_completed, progress_total, progress_message, result, "
    + "failure_type, failure_message, failure_traceback, is_cancel_requested, orphan_count"
)


class SqliteJobStore(JobStore):
    """
    Keeps jobs in an SQLite database file, so queued jobs and history survive a restart.

    The database uses write-ahead logging and stores times as microseconds since the Unix epoch, read back in UTC.
    Its layout is versioned with ``PRAGMA user_version``; an older database is upgraded when
    opened, and one written by a newer layout is refused. One queue at a time may use a file, so the store locks it
    until closed: no other connection, not even a reading one, can use it meanwhile.

    Queued jobs are marked ready once their time has come, and indexed by that mark, so finding the next job does not
    scan the delayed ones.
    """

    SCHEMA_VERSION: ClassVar[int] = 3

    def __init__(self, path: str | PathLike[str]) -> None:
        """
        Open or create the database.

        Parameters
        ----------
        path : str | PathLike[str]
            Database file, created with its tables if missing; ``":memory:"`` for a database that is not saved.

        Raises
        ------
        sqlite3.OperationalError
            If another store, e.g. of another process, has the file open.
        sqlite3.DatabaseError
            If the file is not an SQLite database, or its layout is newer than ``SCHEMA_VERSION``.
        """
        self._connection: sqlite3.Connection = sqlite3.connect(path, check_same_thread=False, autocommit=True)
        self._connection.row_factory = sqlite3.Row
        try:
            self._connection.execute("PRAGMA locking_mode = EXCLUSIVE")
            self._connection.execute("PRAGMA journal_mode = WAL")
            self._connection.execute("PRAGMA synchronous = NORMAL")
            with self._transaction("EXCLUSIVE"):
                self._prepare_schema()
        except BaseException:
            self._connection.close()
            raise

    def insert(self, draft: JobDraft) -> Job:
        """
        Add a queued job, numbered after every job added before.

        Parameters
        ----------
        draft : JobDraft
            Job to add.

        Returns
        -------
        Job
            Stored job, with its sequence.

        Raises
        ------
        ValueError
            If a job with the same identifier exists.
        """
        if self.get(draft.job_id) is not None:
            raise ValueError(f"A job with the identifier {draft.job_id!r} exists.")
        cursor: sqlite3.Cursor = self._connection.execute(
            "INSERT INTO jobs (job_id, task_name, payload, label, state, priority, is_preemptible, failure_count, "
            + "created_at, available_at, is_ready, progress_completed, progress_message) "
            + "VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, 0, '')",
            (
                draft.job_id,
                draft.task_name,
                draft.payload,
                draft.label,
                JobState.QUEUED.value,
                draft.priority,
                draft.is_preemptible,
                self._to_microseconds(draft.created_at),
                self._to_microseconds(draft.available_at),
                draft.available_at <= draft.created_at,
            ),
        )
        sequence: int | None = cursor.lastrowid
        if sequence is None:
            raise sqlite3.DatabaseError("SQLite returned no row identifier for the inserted job.")
        return draft.to_job(sequence)

    def get(self, job_id: JobId) -> Job | None:
        """
        Read one job.

        Parameters
        ----------
        job_id : JobId
            Identifier of the job.

        Returns
        -------
        Job | None
            The job, or ``None`` if no job has the identifier.
        """
        row: sqlite3.Row | None = self._connection.execute(
            f"SELECT {_COLUMNS} FROM jobs WHERE job_id = ?", (job_id,)
        ).fetchone()
        return None if row is None else self._job_from_row(row)

    def list_jobs(self, query: JobQuery) -> list[Job]:
        """
        List the jobs that match a query.

        Parameters
        ----------
        query : JobQuery
            Filter, order and paging.

        Returns
        -------
        list[Job]
            Matching jobs in the order of the query.
        """
        conditions: list[str] = []
        parameters: list[str | int] = []
        if query.states is not None:
            conditions.append(f"state IN ({self._placeholders(len(query.states))})")
            parameters.extend(state.value for state in query.states)
        if query.task_names is not None:
            conditions.append(f"task_name IN ({self._placeholders(len(query.task_names))})")
            parameters.extend(query.task_names)
        if query.finished_before is not None:
            conditions.append("finished_at < ?")
            parameters.append(self._to_microseconds(query.finished_before))
        where: str = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        order: str
        match query.order:
            case JobOrder.RUN_ORDER:
                order = "priority DESC, sequence ASC"
            case JobOrder.OLDEST_FIRST:
                order = "sequence ASC"
            case JobOrder.NEWEST_FIRST:
                order = "sequence DESC"
        parameters.extend((-1 if query.limit is None else query.limit, query.offset))
        rows: list[sqlite3.Row] = self._connection.execute(
            f"SELECT {_COLUMNS} FROM jobs {where} ORDER BY {order} LIMIT ? OFFSET ?", parameters
        ).fetchall()
        return [self._job_from_row(row) for row in rows]

    def find_next(
        self, task_names: Collection[str], now: datetime, skipped_job_ids: Collection[JobId] = ()
    ) -> Job | None:
        """
        Find the queued job to start next among some tasks: highest priority, then lowest sequence.

        Parameters
        ----------
        task_names : Collection[str]
            Tasks whose jobs may start.
        now : datetime
            Current time; jobs available later are skipped.
        skipped_job_ids : Collection[JobId], optional
            Jobs to pass over.

        Returns
        -------
        Job | None
            The job, or ``None`` if none is ready.
        """
        if not task_names:
            return None
        self._mark_ready_jobs(now)
        # Left to choose, SQLite takes the availability index and sorts every ready job. The time is checked again, as
        # a job stays marked when the clock is set back.
        row: sqlite3.Row | None = self._connection.execute(
            f"SELECT {_COLUMNS} FROM jobs INDEXED BY jobs_run_order "
            + f"WHERE state = ? AND is_ready = 1 AND task_name IN ({self._placeholders(len(task_names))}) "
            + f"AND available_at <= ? AND job_id NOT IN ({self._placeholders(len(skipped_job_ids))}) "
            + "ORDER BY priority DESC, sequence ASC LIMIT 1",
            (JobState.QUEUED.value, *task_names, self._to_microseconds(now), *skipped_job_ids),
        ).fetchone()
        return None if row is None else self._job_from_row(row)

    def next_available_at(self, task_names: Collection[str], now: datetime) -> datetime | None:
        """
        Earliest time a queued job of some tasks that is not ready yet becomes available.

        Parameters
        ----------
        task_names : Collection[str]
            Tasks to consider.
        now : datetime
            Current time.

        Returns
        -------
        datetime | None
            Earliest ``available_at`` after ``now``, or ``None`` if no such job is queued.
        """
        if not task_names:
            return None
        row: sqlite3.Row | None = self._connection.execute(
            "SELECT available_at FROM jobs WHERE state = ? AND task_name IN "
            + f"({self._placeholders(len(task_names))}) AND available_at > ? ORDER BY available_at LIMIT 1",
            (JobState.QUEUED.value, *task_names, self._to_microseconds(now)),
        ).fetchone()
        return None if row is None else self._from_microseconds(int(row[0]))

    def update(self, job: Job) -> None:
        """
        Replace a stored job with a changed snapshot of it.

        Parameters
        ----------
        job : Job
            Changed job; its identifier selects the stored one, whose sequence is kept.

        Raises
        ------
        JobNotFoundError
            If no job has its identifier.
        """
        failure: JobFailure | None = job.failure
        cursor: sqlite3.Cursor = self._connection.execute(
            # A job with a new time waits until ``find_next`` marks it; the right-hand side reads the stored time.
            "UPDATE jobs SET is_ready = (is_ready AND available_at = ?), "
            + "task_name = ?, payload = ?, label = ?, state = ?, priority = ?, is_preemptible = ?, "
            + "failure_count = ?, created_at = ?, available_at = ?, started_at = ?, finished_at = ?, "
            + "progress_completed = ?, progress_total = ?, progress_message = ?, result = ?, failure_type = ?, "
            + "failure_message = ?, failure_traceback = ?, is_cancel_requested = ?, orphan_count = ? WHERE job_id = ?",
            (
                self._to_microseconds(job.available_at),
                job.task_name,
                job.payload,
                job.label,
                job.state.value,
                job.priority,
                job.is_preemptible,
                job.failure_count,
                self._to_microseconds(job.created_at),
                self._to_microseconds(job.available_at),
                None if job.started_at is None else self._to_microseconds(job.started_at),
                None if job.finished_at is None else self._to_microseconds(job.finished_at),
                job.progress.completed,
                job.progress.total,
                job.progress.message,
                job.result,
                None if failure is None else failure.error_type,
                None if failure is None else failure.message,
                None if failure is None else failure.traceback,
                job.is_cancel_requested,
                job.orphan_count,
                job.job_id,
            ),
        )
        if cursor.rowcount == 0:
            raise JobNotFoundError(job.job_id)

    def delete(self, job_ids: Collection[JobId]) -> None:
        """
        Remove jobs, all or none of them; unknown identifiers are ignored.

        Parameters
        ----------
        job_ids : Collection[JobId]
            Jobs to remove.
        """
        with self._transaction("IMMEDIATE"):
            self._connection.executemany("DELETE FROM jobs WHERE job_id = ?", [(job_id,) for job_id in job_ids])

    def close(self) -> None:
        """Close the database connection."""
        self._connection.close()

    def _mark_ready_jobs(self, now: datetime) -> None:
        # Left to choose, SQLite takes the availability index and scans the marked jobs too. The state is a literal, as
        # SQLite uses a partial index only for conditions it can compare with the index.
        self._connection.execute(
            "UPDATE jobs INDEXED BY jobs_waiting SET is_ready = 1 "
            + "WHERE state = 'queued' AND is_ready = 0 AND available_at <= ?",
            (self._to_microseconds(now),),
        )

    @contextmanager
    def _transaction(self, mode: Literal["IMMEDIATE", "EXCLUSIVE"]) -> Generator[None]:
        self._connection.execute(f"BEGIN {mode}")
        try:
            yield
        except BaseException:
            self._connection.execute("ROLLBACK")
            raise
        self._connection.execute("COMMIT")

    def _prepare_schema(self) -> None:
        version: int = int(self._connection.execute("PRAGMA user_version").fetchone()[0])
        if version > self.SCHEMA_VERSION:
            raise sqlite3.DatabaseError(
                f"The database layout version {version} is newer than {self.SCHEMA_VERSION}, which this release reads."
            )
        if version == self.SCHEMA_VERSION:
            return
        if version == 0:
            self._create_first_layout()
        if version < 2:
            self._connection.execute("ALTER TABLE jobs ADD COLUMN is_cancel_requested INTEGER NOT NULL DEFAULT 0")
            self._connection.execute("ALTER TABLE jobs ADD COLUMN orphan_count INTEGER NOT NULL DEFAULT 0")
        self._connection.execute("ALTER TABLE jobs ADD COLUMN is_ready INTEGER NOT NULL DEFAULT 0")
        self._connection.execute("DROP INDEX jobs_run_order")
        self._connection.execute(
            "CREATE INDEX jobs_run_order ON jobs (state, is_ready, task_name, priority DESC, sequence)"
        )
        self._connection.execute(
            "CREATE INDEX jobs_waiting ON jobs (available_at) WHERE state = 'queued' AND is_ready = 0"
        )
        self._connection.execute(f"PRAGMA user_version = {self.SCHEMA_VERSION}")

    def _create_first_layout(self) -> None:
        self._connection.execute(
            """
            CREATE TABLE jobs (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL UNIQUE,
                task_name TEXT NOT NULL,
                payload TEXT NOT NULL,
                label TEXT NOT NULL,
                state TEXT NOT NULL,
                priority INTEGER NOT NULL,
                is_preemptible INTEGER NOT NULL,
                failure_count INTEGER NOT NULL,
                created_at INTEGER NOT NULL,
                available_at INTEGER NOT NULL,
                started_at INTEGER,
                finished_at INTEGER,
                progress_completed INTEGER NOT NULL,
                progress_total INTEGER,
                progress_message TEXT NOT NULL,
                result TEXT,
                failure_type TEXT,
                failure_message TEXT,
                failure_traceback TEXT
            )
            """
        )
        for index in (
            "jobs_run_order ON jobs (state, task_name, priority DESC, sequence)",
            "jobs_availability ON jobs (state, available_at, task_name)",
            "jobs_finished_at ON jobs (finished_at)",
        ):
            self._connection.execute(f"CREATE INDEX {index}")

    def _job_from_row(self, row: sqlite3.Row) -> Job:
        failure_type: str | None = row["failure_type"]
        progress_total: int | None = row["progress_total"]
        return Job(
            job_id=JobId(str(row["job_id"])),
            task_name=str(row["task_name"]),
            payload=str(row["payload"]),
            label=str(row["label"]),
            state=JobState(row["state"]),
            priority=int(row["priority"]),
            is_preemptible=bool(row["is_preemptible"]),
            sequence=int(row["sequence"]),
            failure_count=int(row["failure_count"]),
            created_at=self._from_microseconds(int(row["created_at"])),
            available_at=self._from_microseconds(int(row["available_at"])),
            started_at=self._optional_time(row["started_at"]),
            finished_at=self._optional_time(row["finished_at"]),
            progress=JobProgress(
                completed=int(row["progress_completed"]), total=progress_total, message=str(row["progress_message"])
            ),
            result=row["result"],
            failure=None
            if failure_type is None
            else JobFailure(
                error_type=failure_type,
                message=str(row["failure_message"]),
                traceback=str(row["failure_traceback"]),
            ),
            is_cancel_requested=bool(row["is_cancel_requested"]),
            orphan_count=int(row["orphan_count"]),
        )

    @staticmethod
    def _placeholders(count: int) -> str:
        return ", ".join("?" * count)

    @staticmethod
    def _to_microseconds(moment: datetime) -> int:
        return (moment - _EPOCH) // _MICROSECOND

    @staticmethod
    def _from_microseconds(microseconds: int) -> datetime:
        return _EPOCH + timedelta(microseconds=microseconds)

    @classmethod
    def _optional_time(cls, microseconds: int | None) -> datetime | None:
        return None if microseconds is None else cls._from_microseconds(microseconds)
