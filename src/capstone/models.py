"""Dependency-free domain models for multi-step queue workflows.

The models contain synthetic operational state only. They must not be used to
store patient names, identifiers, clinical notes, or test results.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import List, Optional, Tuple


class VisitVariant(str, Enum):
    APE = "ape"
    DENGUE = "dengue"
    ALA_CARTE = "ala_carte"


class ArrivalMode(str, Enum):
    WALK_IN = "walk_in"
    BOOKED = "booked"


class VisitStatus(str, Enum):
    REGISTERED = "registered"
    IN_PROGRESS = "in_progress"
    AWAITING_RESULTS = "awaiting_results"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class BookingStatus(str, Enum):
    BOOKED = "booked"
    ARRIVED = "arrived"
    CANCELLED = "cancelled"
    NO_SHOW = "no_show"


class TaskStatus(str, Enum):
    BLOCKED = "blocked"
    READY = "ready"
    QUEUED = "queued"
    IN_SERVICE = "in_service"
    PROCESSING = "processing"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


def _require_id(value: str, field_name: str) -> None:
    if not value or not value.strip():
        raise ValueError("{} must be a non-empty string".format(field_name))


@dataclass(frozen=True)
class ServiceTimeRange:
    """Estimated duration of one service, in minutes."""

    minimum_minutes: int
    maximum_minutes: int

    def __post_init__(self) -> None:
        if self.minimum_minutes <= 0:
            raise ValueError("minimum service time must be greater than zero")
        if self.maximum_minutes < self.minimum_minutes:
            raise ValueError("maximum service time cannot be below the minimum")


@dataclass(frozen=True)
class Booking:
    booking_id: str
    visit_id: str
    variant: VisitVariant
    scheduled_for: datetime
    status: BookingStatus = BookingStatus.BOOKED

    def __post_init__(self) -> None:
        _require_id(self.booking_id, "booking_id")
        _require_id(self.visit_id, "visit_id")


@dataclass(frozen=True)
class Station:
    station_id: str
    name: str
    configured_staff_count: int
    minimum_coverage: int = 1
    capacity_type: str = "staff"
    assumption: Optional[str] = None

    def __post_init__(self) -> None:
        _require_id(self.station_id, "station_id")
        _require_id(self.name, "station name")
        if self.capacity_type not in ("staff", "tray"):
            raise ValueError("capacity_type must be 'staff' or 'tray'")
        if self.capacity_type == "staff":
            if self.minimum_coverage < 1:
                raise ValueError("minimum coverage must be at least one staff member")
            if self.configured_staff_count < self.minimum_coverage:
                raise ValueError("configured staffing cannot be below minimum coverage")
        elif self.configured_staff_count != 0 or self.minimum_coverage != 0:
            raise ValueError("tray-capacity stations cannot have staff counts or coverage")


@dataclass(frozen=True)
class StaffBreak:
    starts_at: datetime
    duration_minutes: int = 60

    def __post_init__(self) -> None:
        if self.duration_minutes <= 0:
            raise ValueError("break duration must be greater than zero")

    @property
    def ends_at(self) -> datetime:
        return self.starts_at + timedelta(minutes=self.duration_minutes)


@dataclass(frozen=True)
class StaffMember:
    """Synthetic staff identity and station qualifications for simulation."""

    staff_id: str
    home_station_id: str
    qualified_station_ids: Tuple[str, ...]
    shift_starts_at: datetime
    shift_ends_at: datetime
    breaks: Tuple[StaffBreak, ...] = field(default_factory=tuple)
    current_station_id: Optional[str] = None

    def __post_init__(self) -> None:
        _require_id(self.staff_id, "staff_id")
        _require_id(self.home_station_id, "home_station_id")
        if self.shift_ends_at <= self.shift_starts_at:
            raise ValueError("staff shift must end after it starts")
        if self.home_station_id not in self.qualified_station_ids:
            raise ValueError("home station must be included in staff qualifications")
        if self.current_station_id and self.current_station_id not in self.qualified_station_ids:
            raise ValueError("current station must be in staff qualifications")

        ordered_breaks = sorted(self.breaks, key=lambda item: item.starts_at)
        previous_end: Optional[datetime] = None
        for staff_break in ordered_breaks:
            if staff_break.starts_at < self.shift_starts_at or staff_break.ends_at > self.shift_ends_at:
                raise ValueError("staff breaks must fall within the scheduled shift")
            if previous_end and staff_break.starts_at < previous_end:
                raise ValueError("staff breaks cannot overlap")
            previous_end = staff_break.ends_at


@dataclass(frozen=True)
class WorkflowStep:
    """Reusable definition for one service step in a visit workflow."""

    step_id: str
    label: str
    station_id: str
    service_time: ServiceTimeRange
    depends_on: Tuple[str, ...] = field(default_factory=tuple)
    requires_material_ready: bool = False
    background_only: bool = False
    assumption: Optional[str] = None

    def __post_init__(self) -> None:
        _require_id(self.step_id, "step_id")
        _require_id(self.label, "step label")
        _require_id(self.station_id, "station_id")
        if self.step_id in self.depends_on:
            raise ValueError("a workflow step cannot depend on itself")


@dataclass(frozen=True)
class BatchHandoff:
    """Rule for collecting units before a batch is released downstream."""

    collect_step_id: str
    release_step_id: str
    capacity: int
    analyzer_capacity: int
    items_per_collection: int
    transport_time: ServiceTimeRange
    processing_time: Optional[ServiceTimeRange] = None
    pickup_interval_minutes: int = 60

    def __post_init__(self) -> None:
        _require_id(self.collect_step_id, "batch collect step")
        _require_id(self.release_step_id, "batch release step")
        if self.capacity <= 0 or self.analyzer_capacity <= 0 or self.items_per_collection <= 0:
            raise ValueError("tray capacity, analyzer capacity, and items per collection must be positive")
        if self.pickup_interval_minutes <= 0:
            raise ValueError("pickup interval must be positive")
        if self.analyzer_capacity < self.items_per_collection or self.analyzer_capacity % self.items_per_collection:
            raise ValueError("analyzer capacity must fit whole sample sets")


@dataclass(frozen=True)
class BatchProcessor:
    """One machine that processes sample sets in batches without station staff."""

    processor_id: str
    collect_step_id: str
    release_step_id: str
    capacity: int
    items_per_collection: int
    processing_time: ServiceTimeRange

    def __post_init__(self) -> None:
        _require_id(self.processor_id, "batch processor id")
        _require_id(self.collect_step_id, "batch collect step")
        _require_id(self.release_step_id, "batch release step")
        if self.capacity <= 0 or self.items_per_collection <= 0:
            raise ValueError("batch capacity and items per collection must be positive")


@dataclass(frozen=True)
class WorkflowTemplate:
    """A variant-specific set of steps and prerequisite relationships."""

    template_id: str
    variant: VisitVariant
    steps: Tuple[WorkflowStep, ...]
    batch_handoff: Optional[BatchHandoff] = None
    blood_batch_processor: Optional[BatchProcessor] = None

    def __post_init__(self) -> None:
        _require_id(self.template_id, "template_id")
        if not self.steps:
            raise ValueError("workflow template must contain at least one step")
        step_ids = [step.step_id for step in self.steps]
        if len(step_ids) != len(set(step_ids)):
            raise ValueError("workflow step IDs must be unique within a template")

        step_id_set = set(step_ids)
        if self.batch_handoff:
            if self.batch_handoff.collect_step_id not in step_id_set:
                raise ValueError("batch handoff references an unknown collection step")
            if self.batch_handoff.release_step_id not in step_id_set:
                raise ValueError("batch handoff references an unknown release step")
        if self.blood_batch_processor:
            if self.blood_batch_processor.collect_step_id not in step_id_set:
                raise ValueError("blood batch processor references an unknown collection step")
            if self.blood_batch_processor.release_step_id not in step_id_set:
                raise ValueError("blood batch processor references an unknown release step")
        for step in self.steps:
            unknown_dependencies = set(step.depends_on) - step_id_set
            if unknown_dependencies:
                raise ValueError(
                    "step {} references unknown dependencies: {}".format(
                        step.step_id, ", ".join(sorted(unknown_dependencies))
                    )
                )

        # Reject cycles so a workflow cannot leave tasks permanently blocked.
        pending = {step.step_id: set(step.depends_on) for step in self.steps}
        resolved = set()
        while pending:
            newly_resolved = {step_id for step_id, deps in pending.items() if deps <= resolved}
            if not newly_resolved:
                raise ValueError("workflow dependencies must be acyclic")
            resolved.update(newly_resolved)
            for step_id in newly_resolved:
                del pending[step_id]


@dataclass
class Visit:
    """One synthetic service visit; contains no personal or clinical data."""

    visit_id: str
    variant: VisitVariant
    arrival_mode: ArrivalMode
    arrived_at: datetime
    task_ids: List[str] = field(default_factory=list)
    booking_id: Optional[str] = None
    payment_ticket_id: Optional[str] = None
    service_ticket_id: Optional[str] = None
    specimen_ready_at: Optional[datetime] = None
    specimen_readiness_failures: int = 0
    status: VisitStatus = VisitStatus.REGISTERED

    def __post_init__(self) -> None:
        _require_id(self.visit_id, "visit_id")
        if self.arrival_mode == ArrivalMode.BOOKED and not self.booking_id:
            raise ValueError("booked visits must reference a booking")


@dataclass
class ServiceTask:
    """One visit's instance of a workflow step.

    A physical station queue is derived from tasks whose status is QUEUED and
    whose station_id matches that station; queue counts are not stored twice.
    """

    task_id: str
    visit_id: str
    step_id: str
    station_id: str
    service_time: ServiceTimeRange
    created_at: datetime
    depends_on_task_ids: Tuple[str, ...] = field(default_factory=tuple)
    status: TaskStatus = TaskStatus.BLOCKED
    material_ready_delay_minutes: int = 0
    material_ready_at: Optional[datetime] = None
    ready_at: Optional[datetime] = None
    enqueued_at: Optional[datetime] = None
    service_started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    actual_service_minutes: Optional[int] = None
    processing_started_at: Optional[datetime] = None
    processing_until: Optional[datetime] = None

    def __post_init__(self) -> None:
        _require_id(self.task_id, "task_id")
        _require_id(self.visit_id, "visit_id")
        _require_id(self.step_id, "step_id")
        _require_id(self.station_id, "station_id")
        if self.task_id in self.depends_on_task_ids:
            raise ValueError("a task cannot depend on itself")
        if self.material_ready_delay_minutes < 0:
            raise ValueError("material readiness delay cannot be negative")
        self._validate_timestamps()

    def _validate_timestamps(self) -> None:
        timeline = [
            value
            for value in (
                self.material_ready_at,
                self.ready_at,
                self.enqueued_at,
                self.service_started_at,
                self.processing_started_at,
                self.processing_until,
                self.completed_at,
            )
            if value is not None
        ]
        if any(later < earlier for earlier, later in zip(timeline, timeline[1:])):
            raise ValueError("task timestamps must be in chronological order")
        if self.status == TaskStatus.QUEUED and self.enqueued_at is None:
            raise ValueError("queued tasks require an enqueued_at timestamp")
        if self.status == TaskStatus.IN_SERVICE and self.service_started_at is None:
            raise ValueError("in-service tasks require a service_started_at timestamp")
        if self.status == TaskStatus.PROCESSING and (self.processing_started_at is None or self.processing_until is None):
            raise ValueError("processing tasks require background processing timestamps")
        if self.status == TaskStatus.COMPLETED and self.completed_at is None:
            raise ValueError("completed tasks require a completed_at timestamp")

    def mark_ready(self, at: datetime) -> None:
        if self.status != TaskStatus.BLOCKED:
            raise ValueError("only blocked tasks can become ready")
        if at < self.created_at:
            raise ValueError("a task cannot become ready before it is created")
        if self.material_ready_at and at < self.material_ready_at:
            raise ValueError("a task cannot become ready before its required material")
        self.ready_at = at
        self.status = TaskStatus.READY

    def enqueue(self, at: datetime) -> None:
        if self.status != TaskStatus.READY:
            raise ValueError("only ready tasks can enter a station queue")
        if self.ready_at and at < self.ready_at:
            raise ValueError("a task cannot be queued before it is ready")
        self.enqueued_at = at
        self.status = TaskStatus.QUEUED

    def start_service(self, at: datetime) -> None:
        if self.status != TaskStatus.QUEUED:
            raise ValueError("only queued tasks can begin service")
        if self.enqueued_at and at < self.enqueued_at:
            raise ValueError("service cannot start before the task is queued")
        self.service_started_at = at
        self.status = TaskStatus.IN_SERVICE

    def complete_service(self, at: datetime) -> None:
        if self.status != TaskStatus.IN_SERVICE:
            raise ValueError("only in-service tasks can be completed")
        if self.service_started_at and at < self.service_started_at:
            raise ValueError("service cannot complete before it starts")
        self.completed_at = at
        self.status = TaskStatus.COMPLETED
        if self.service_started_at:
            self.actual_service_minutes = int((at - self.service_started_at).total_seconds() // 60)

    def start_processing(self, at: datetime, duration_minutes: int) -> None:
        if self.status != TaskStatus.READY:
            raise ValueError("only ready background tasks can begin processing")
        if duration_minutes <= 0:
            raise ValueError("background processing duration must be positive")
        self.processing_started_at = at
        self.processing_until = at + timedelta(minutes=duration_minutes)
        self.status = TaskStatus.PROCESSING

    def complete_processing(self, at: datetime) -> None:
        if self.status != TaskStatus.PROCESSING or self.processing_until is None:
            raise ValueError("only active background tasks can complete processing")
        if at < self.processing_until:
            raise ValueError("background processing cannot complete before its scheduled time")
        self.completed_at = self.processing_until
        self.status = TaskStatus.COMPLETED
