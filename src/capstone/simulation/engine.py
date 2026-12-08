"""Small discrete-time simulation for the fixed-capacity APE workflow."""

import random
import copy
from dataclasses import replace
from datetime import date, datetime, time, timedelta
from typing import Dict, List, Optional

from capstone.models import (
    ArrivalMode,
    Booking,
    BookingStatus,
    ServiceTask,
    Station,
    TaskStatus,
    Visit,
    VisitStatus,
    VisitVariant,
    WorkflowTemplate,
)
from capstone.simulation.orchestrator import QueueOrchestrator
from capstone.simulation.model_advisor import LiteLLMTaskAdvisor


class SimulationEngine:
    """In-memory workflow runner with selectable baseline and queue-aware policies."""

    def __init__(
        self,
        workflow: WorkflowTemplate,
        stations: Dict[str, Station],
        seed: int = 42,
        start_at: Optional[datetime] = None,
        end_date: Optional[date] = None,
        opens_at: Optional[time] = None,
        closes_at: Optional[time] = None,
        staff_config: Optional[dict] = None,
        auto_approve_staff_moves: bool = False,
        model_advisor: Optional[LiteLLMTaskAdvisor] = None,
        automatic_arrivals_enabled: bool = False,
        automatic_arrival_samples_ready: bool = True,
        routing_policy: str = "queue_aware",
    ) -> None:
        self.workflow = workflow
        self.stations = stations
        self.staff_config = staff_config or {"staff": [], "break_policy": {}}
        self.auto_approve_staff_moves = bool(auto_approve_staff_moves)
        self.model_advisor = model_advisor or LiteLLMTaskAdvisor()
        self.automatic_arrivals_enabled = bool(automatic_arrivals_enabled)
        self.automatic_arrival_samples_ready = bool(automatic_arrival_samples_ready)
        self.routing_policy = self._validate_routing_policy(routing_policy)
        self.synthetic_arrival_count = 0
        self.arrival_rng = random.Random(seed + 10007)
        self._arrival_rate_by_hour = {}
        self.route_rng = random.Random(seed + 30011)
        self.seed = seed
        self.rng = random.Random(seed)
        self.start_at = start_at or datetime(2026, 12, 7, 6, 0)
        self.clock = self.start_at
        self.end_date = end_date or self.start_at.date()
        self.opens_at = opens_at or time(6, 0)
        self.closes_at = closes_at or time(17, 0)
        if self.closes_at <= self.opens_at:
            raise ValueError("closing time must be later than opening time")
        if self.end_date < self.start_at.date():
            raise ValueError("simulation end date cannot be before its start date")
        if not self._is_open(self.start_at):
            raise ValueError("simulation must start during operating hours, Monday through Saturday")
        self.end_at = datetime.combine(self.end_date, self.closes_at)
        self.overtime_mode = False
        self.overtime_started_at: Optional[datetime] = None
        self.overtime_staff_peak_count = 0
        self.staff_break_schedule = self._build_staff_break_schedule()
        self.orchestrator = QueueOrchestrator()
        self.current_station_by_staff = {
            member["id"]: member["home_station_id"]
            for member in self.staff_config.get("staff", [])
        }
        self.active_staff_by_task: Dict[str, str] = {}
        self.staff_move_recommendations: List[dict] = []
        self.staff_move_decisions = set()
        self._staff_move_number = 0
        self.simulation_started = False
        self.duration_mode: Optional[str] = None
        self.visits: Dict[str, Visit] = {}
        self.tasks: Dict[str, ServiceTask] = {}
        self.bookings: Dict[str, Booking] = {}
        self.booking_samples_ready: Dict[str, bool] = {}
        self.active_until: Dict[str, datetime] = {}
        self.background_until: Dict[str, datetime] = {}
        self.specimen_tray_items = 0
        self.specimen_tray_visits: List[str] = []
        self.specimen_batches_in_transit: List[dict] = []
        self.next_specimen_pickup_at = (
            self.start_at + timedelta(minutes=workflow.batch_handoff.pickup_interval_minutes)
            if workflow.batch_handoff else None
        )
        self.blood_samples_waiting: List[str] = []
        self.blood_batches_waiting: List[dict] = []
        self.active_blood_batch: Optional[dict] = None
        self.specimen_batches_waiting: List[dict] = []
        self.active_specimen_batch: Optional[dict] = None
        self._visit_number = 0
        self._task_number = 0
        self._booking_number = 0
        self._payment_ticket_number = 0
        self._service_ticket_number = 0
        self._revision = 0
        self._forecast_revision = -1
        self._forecast_cache = None
        self._priority_context_cache = None
        self.overtime_minutes_total = 0

    def reset(self) -> None:
        self.__init__(
            self.workflow,
            self.stations,
            self.seed,
            self.start_at,
            self.end_date,
            self.opens_at,
            self.closes_at,
            self.staff_config,
            self.auto_approve_staff_moves,
            self.model_advisor,
            self.automatic_arrivals_enabled,
            self.automatic_arrival_samples_ready,
            self.routing_policy,
        )

    def configure_window(
        self,
        start_at: datetime,
        end_date: date,
        opens_at: time,
        closes_at: time,
    ) -> None:
        replacement = SimulationEngine(
            self.workflow,
            self.stations,
            self.seed,
            start_at,
            end_date,
            opens_at,
            closes_at,
            self.staff_config,
            self.auto_approve_staff_moves,
            self.model_advisor,
            self.automatic_arrivals_enabled,
            self.automatic_arrival_samples_ready,
            self.routing_policy,
        )
        self.__dict__.update(replacement.__dict__)

    def set_auto_approve_staff_moves(self, enabled: bool) -> None:
        self.auto_approve_staff_moves = bool(enabled)
        self._revision += 1

    @staticmethod
    def _validate_routing_policy(policy: str) -> str:
        if policy not in ("fifo", "queue_aware"):
            raise ValueError("routing_policy must be 'fifo' or 'queue_aware'")
        return policy

    def set_routing_policy(self, policy: str) -> None:
        if self.clock > self.start_at:
            raise ValueError("routing policy can only change before simulated time advances; reset first")
        self.routing_policy = self._validate_routing_policy(policy)
        self._revision += 1

    def _event_rng(self, namespace: str, identifier: str) -> random.Random:
        """Give each stochastic event a stable draw, independent of dispatch order."""
        import hashlib
        key = "{}:{}:{}".format(self.seed, namespace, identifier).encode("utf-8")
        return random.Random(int.from_bytes(hashlib.sha256(key).digest()[:8], "big"))

    def _duration_for_task(self, task: ServiceTask) -> int:
        if self.duration_mode == "minimum":
            return task.service_time.minimum_minutes
        if self.duration_mode == "maximum":
            return task.service_time.maximum_minutes
        return self._event_rng("service-duration", task.task_id).randint(
            task.service_time.minimum_minutes, task.service_time.maximum_minutes
        )

    def set_ai_advisor_enabled(self, enabled: bool) -> None:
        self.model_advisor.set_enabled(enabled)
        self._revision += 1

    def set_automatic_arrivals(self, enabled: bool, samples_ready: Optional[bool] = None) -> None:
        self.automatic_arrivals_enabled = bool(enabled)
        if samples_ready is not None:
            self.automatic_arrival_samples_ready = bool(samples_ready)
        self._revision += 1

    def _arrival_profile(self, at: datetime) -> tuple:
        hour = at.hour
        if at.weekday() == 5:
            if hour < 12:
                return (8, 15)
            return (6, 10)
        if hour < 7:
            return (3, 3)
        if hour < 11:
            return (8, 8)
        return (3, 8)

    def _synthetic_arrival_rate(self, at: datetime) -> float:
        key = (at.date(), at.hour)
        if key not in self._arrival_rate_by_hour:
            minimum, maximum = self._arrival_profile(at)
            self._arrival_rate_by_hour[key] = self.arrival_rng.uniform(minimum, maximum)
        return self._arrival_rate_by_hour[key]

    def _generate_synthetic_arrival_if_due(self) -> None:
        if not self.automatic_arrivals_enabled or not self._is_open(self.clock) or self.clock >= self.end_at:
            return
        visitors_per_hour = self._synthetic_arrival_rate(self.clock)
        if self.arrival_rng.random() >= visitors_per_hour / 60.0:
            return
        visit_id = self._new_visit_id()
        self._create_visit(
            visit_id=visit_id,
            variant=self.workflow.variant,
            arrival_mode=ArrivalMode.WALK_IN,
            booking_id=None,
            samples_ready=self.automatic_arrival_samples_ready,
        )
        self.synthetic_arrival_count += 1
        self.simulation_started = True

    def _is_open(self, at: datetime) -> bool:
        return (
            at.weekday() <= 5
            and self.opens_at <= at.time() < self.closes_at
        )

    def _has_pending_work(self) -> bool:
        return any(visit.status == VisitStatus.IN_PROGRESS for visit in self.visits.values())

    def _has_pending_staff_tasks(self, visit_ids=None) -> bool:
        steps_by_id = {step.step_id: step for step in self.workflow.steps}
        for task in self.tasks.values():
            if visit_ids is not None and task.visit_id not in visit_ids:
                continue
            step = steps_by_id[task.step_id]
            if step.background_only or task.status in (TaskStatus.COMPLETED, TaskStatus.CANCELLED):
                continue
            return True
        return False

    @property
    def finished(self) -> bool:
        return self.clock >= self.end_at and not self._has_pending_staff_tasks()

    def _staff_capacity(self, station: Station) -> int:
        if station.capacity_type == "tray":
            return 0
        is_shared_unit = any(
            member["home_station_id"] == station.station_id
            and member.get("break_group") == "radiology_imaging"
            for member in self.staff_config.get("staff", [])
        )
        if is_shared_unit and not self.overtime_mode:
            # The room is still capped at one service; shared unit capacity is
            # enforced across all three rooms inside _dispatch().
            return station.configured_staff_count
        if self.overtime_mode:
            return self._overtime_staff_by_station().get(station.station_id, station.minimum_coverage)
        if not self.current_station_by_staff:
            return max(0, station.configured_staff_count - self._staff_on_break_count(station.station_id))
        assigned = sum(1 for current in self.current_station_by_staff.values() if current == station.station_id)
        return max(0, assigned - self._staff_on_break_count(station.station_id))

    def _station_queue(self, station_id: str) -> List[ServiceTask]:
        return [
            task for task in self.tasks.values()
            if task.station_id == station_id and task.status == TaskStatus.QUEUED
        ]

    def _priority_details(self, task: ServiceTask) -> dict:
        if self.routing_policy == "fifo":
            return {
                "score": 0,
                "wait_minutes": max(0, int((self.clock - (task.enqueued_at or task.created_at)).total_seconds() // 60)),
                "queue_pressure": 0,
                "downstream_count": 0,
                "reason": "FIFO order; no multidimensional score applied",
            }
        context = self._priority_context()
        capacity = self._staff_capacity(self.stations[task.station_id])
        details = self.orchestrator.score(
            task,
            self.clock,
            context["queue_counts"].get(task.station_id, 0),
            capacity,
            context["downstream_counts"].get(task.task_id, 0),
        )
        advice = self.model_advisor.poll()
        if self.routing_policy == "queue_aware" and advice and task.task_id in advice["ranked_task_ids"]:
            rank = advice["ranked_task_ids"].index(task.task_id)
            # Keep model influence bounded so waiting time and explicit queue
            # guardrails continue to dominate dispatch decisions.
            details["model_rank"] = rank + 1
            details["model_reason"] = advice["reason_by_task"].get(task.task_id, "")
            details["score"] += min(10, max(0, len(advice["ranked_task_ids"]) - rank))
        return details

    def _priority_context(self) -> dict:
        if self._priority_context_cache is None:
            queue_counts = {}
            downstream_counts = {}
            for task in self.tasks.values():
                if task.status == TaskStatus.QUEUED:
                    queue_counts[task.station_id] = queue_counts.get(task.station_id, 0) + 1
                if task.status not in (TaskStatus.COMPLETED, TaskStatus.CANCELLED):
                    for dependency_id in task.depends_on_task_ids:
                        downstream_counts[dependency_id] = downstream_counts.get(dependency_id, 0) + 1
            self._priority_context_cache = {
                "queue_counts": queue_counts,
                "downstream_counts": downstream_counts,
            }
        return self._priority_context_cache

    def _request_ai_advice(self) -> None:
        if not self.model_advisor.state().get("enabled"):
            return
        queued = [task for task in self.tasks.values() if task.status == TaskStatus.QUEUED]
        context = self._priority_context()
        scored = []
        for task in queued:
            details = self.orchestrator.score(
                task,
                self.clock,
                context["queue_counts"].get(task.station_id, 0),
                self._staff_capacity(self.stations[task.station_id]),
                context["downstream_counts"].get(task.task_id, 0),
            )
            scored.append((task, details))
        scored.sort(key=lambda item: (-item[1]["score"], item[0].enqueued_at or item[0].created_at, item[0].task_id))
        candidates = []
        for task, details in scored[:25]:
            candidates.append({
                "task_id": task.task_id,
                "station_id": task.station_id,
                "wait_minutes": details["wait_minutes"],
                "queue_pressure": details["queue_pressure"],
                "downstream_count": details["downstream_count"],
                "deterministic_score": details["score"],
                "estimated_service_minutes": task.service_time.maximum_minutes,
            })
        moves = [
            {
                "recommendation_id": item["recommendation_id"],
                "staff_id": item["staff_id"],
                "source_station_id": item["source_station_id"],
                "target_station_id": item["target_station_id"],
                "reason": item["reason"],
            }
            for item in self._staff_move_proposals()
            if item["status"] == "pending"
        ]
        simulated_minute = int((self.clock - self.start_at).total_seconds() // 60)
        self.model_advisor.request(candidates, moves, simulated_minute)

    def _queue_sort_key(self, task: ServiceTask) -> tuple:
        if self.routing_policy == "fifo":
            return (task.enqueued_at or task.created_at, task.task_id)
        details = self._priority_details(task)
        return (-details["score"], task.enqueued_at or task.created_at, task.task_id)

    def _staff_breaks_overlap_at_station(self, staff_id: str, station_id: str) -> bool:
        target_member_ids = [
            member_id for member_id, current in self.current_station_by_staff.items()
            if current == station_id and member_id != staff_id
        ]
        candidate_breaks = self.staff_break_schedule.get(staff_id, [])
        for candidate_break in candidate_breaks:
            for other_id in target_member_ids:
                for other_break in self.staff_break_schedule.get(other_id, []):
                    if (
                        candidate_break["starts_at"].date() == other_break["starts_at"].date()
                        and candidate_break["starts_at"] < other_break["ends_at"]
                        and other_break["starts_at"] < candidate_break["ends_at"]
                    ):
                        return True
        return False

    def _staffing_pressure(self, station_id: str) -> dict:
        station = self.stations[station_id]
        waiting = len(self._station_queue(station_id))
        active = sum(1 for task_id in self.active_until if self.tasks[task_id].station_id == station_id)
        capacity = self._staff_capacity(station)
        return {"waiting": waiting, "active": active, "capacity": capacity}

    def _staff_move_proposals(self) -> List[dict]:
        if self.overtime_mode or not self.staff_config.get("staff"):
            return list(self.staff_move_recommendations)
        station_ids = [key for key, station in self.stations.items() if station.capacity_type == "staff"]
        pressured = []
        for station_id in station_ids:
            metrics = self._staffing_pressure(station_id)
            if metrics["waiting"] >= 2 and metrics["active"] >= metrics["capacity"] and metrics["capacity"] > 0:
                pressured.append((station_id, metrics))
        pressured.sort(key=lambda item: (-(item[1]["waiting"] / max(1, item[1]["capacity"])), -item[1]["waiting"], item[0]))
        proposed_targets = {item["target_station_id"] for item in self.staff_move_recommendations if item["status"] == "pending"}
        used_donors = {item["source_station_id"] for item in self.staff_move_recommendations if item["status"] == "pending"}
        for target_id, target_metrics in pressured:
            if target_id in proposed_targets:
                continue
            candidates = []
            for member in self.staff_config.get("staff", []):
                staff_id = member["id"]
                source_id = self.current_station_by_staff.get(staff_id)
                if not source_id or source_id == target_id or source_id in used_donors:
                    continue
                if (staff_id, target_id) in self.staff_move_decisions:
                    continue
                if target_id not in member.get("qualified_station_ids", []):
                    continue
                if self._staff_on_break_for_id(staff_id):
                    continue
                if staff_id in self.active_staff_by_task.values():
                    continue
                source_pressure = self._staffing_pressure(source_id)
                source_station = self.stations[source_id]
                if source_pressure["waiting"] or source_pressure["active"] >= source_pressure["capacity"]:
                    continue
                if source_pressure["capacity"] - 1 < source_station.minimum_coverage:
                    continue
                if self._staff_breaks_overlap_at_station(staff_id, target_id):
                    continue
                candidates.append((staff_id, source_id, source_pressure))
            if not candidates:
                continue
            candidates.sort(key=lambda item: (item[2]["waiting"], -item[2]["capacity"], item[0]))
            staff_id, source_id, source_metrics = candidates[0]
            self._staff_move_number += 1
            self.staff_move_recommendations.append({
                "recommendation_id": "MOVE-{:04d}".format(self._staff_move_number),
                "staff_id": staff_id,
                "source_station_id": source_id,
                "source_station": self.stations[source_id].name,
                "target_station_id": target_id,
                "target_station": self.stations[target_id].name,
                "status": "pending",
                "reason": "{} has {} waiting with {}/{} staff busy; {} is qualified for {} and can leave {} above its minimum coverage of {}.".format(
                    self.stations[target_id].name,
                    target_metrics["waiting"],
                    target_metrics["active"],
                    target_metrics["capacity"],
                    staff_id,
                    self.stations[target_id].name,
                    self.stations[source_id].name,
                    source_metrics["capacity"] - 1,
                    self.stations[source_id].minimum_coverage,
                ).strip(),
            })
            proposed_targets.add(target_id)
            used_donors.add(source_id)
        return list(self.staff_move_recommendations)

    def _staff_on_break_for_id(self, staff_id: str) -> bool:
        return any(
            item["starts_at"] <= self.clock < item["ends_at"]
            for item in self.staff_break_schedule.get(staff_id, [])
        )

    def _available_staff_for_station(self, station_id: str) -> List[str]:
        busy_staff = set(self.active_staff_by_task.values())
        shared_station_ids = {
            member["home_station_id"] for member in self.staff_config.get("staff", [])
            if member.get("break_group") == "radiology_imaging"
        }
        use_shared_unit = station_id in shared_station_ids
        return [
            member["id"] for member in self.staff_config.get("staff", [])
            if member["id"] not in busy_staff
            and not self._staff_on_break_for_id(member["id"])
            and (
                self.current_station_by_staff.get(member["id"]) in shared_station_ids
                if use_shared_unit
                else self.current_station_by_staff.get(member["id"]) == station_id
            )
            and station_id in member.get("qualified_station_ids", [])
        ]

    def review_staff_move(self, recommendation_id: str, approve: bool, auto_approved: bool = False) -> None:
        proposal = next((item for item in self.staff_move_recommendations if item["recommendation_id"] == recommendation_id), None)
        if not proposal or proposal["status"] != "pending":
            raise ValueError("staff move recommendation is no longer pending")
        member = next((item for item in self.staff_config.get("staff", []) if item["id"] == proposal["staff_id"]), None)
        if not member or proposal["target_station_id"] not in member.get("qualified_station_ids", []):
            raise ValueError("staff member is not qualified for the recommended station")
        source_id = self.current_station_by_staff.get(proposal["staff_id"])
        if source_id != proposal["source_station_id"]:
            raise ValueError("staff member assignment changed before review")
        if approve:
            source_metrics = self._staffing_pressure(source_id)
            if source_metrics["capacity"] - 1 < self.stations[source_id].minimum_coverage:
                raise ValueError("approval would put the source station below minimum coverage")
            if self._staff_on_break_for_id(proposal["staff_id"]):
                raise ValueError("a staff member cannot move while on break")
            if self._staff_breaks_overlap_at_station(proposal["staff_id"], proposal["target_station_id"]):
                raise ValueError("the move would create overlapping breaks at the target station")
            self.current_station_by_staff[proposal["staff_id"]] = proposal["target_station_id"]
            proposal["status"] = "auto-approved" if auto_approved else "approved"
        else:
            proposal["status"] = "declined"
        self.staff_move_decisions.add((proposal["staff_id"], proposal["target_station_id"]))
        self._revision += 1

    def _apply_autonomous_staff_moves(self) -> None:
        ai_state = self.model_advisor.state()
        ai_selected = set(ai_state.get("recommended_staff_move_ids", []))
        for proposal in self._staff_move_proposals():
            if proposal["status"] != "pending":
                continue
            if ai_state.get("enabled") and proposal["recommendation_id"] not in ai_selected:
                continue
            try:
                self.review_staff_move(proposal["recommendation_id"], approve=True, auto_approved=True)
            except ValueError as error:
                proposal["status"] = "blocked"
                proposal["reason"] += " Automatic approval blocked: {}.".format(error)

    def _build_staff_break_schedule(self) -> dict:
        """Assign one seeded-random hourly break per person without group overlap."""
        policy = self.staff_config.get("break_policy", {})
        members = self.staff_config.get("staff", [])
        if not members or not policy.get("breaks_per_staff", 0):
            return {}
        duration = int(policy.get("duration_minutes", 60))
        window_start = datetime.combine(self.start_at.date(), time.fromisoformat(policy.get("window_start", "10:00")))
        window_end = datetime.combine(self.start_at.date(), time.fromisoformat(policy.get("window_end", "14:00")))
        slot_count = int((window_end - window_start).total_seconds() // 3600)
        groups = {}
        for member in members:
            groups.setdefault(member.get("break_group", member["home_station_id"]), []).append(member)
        schedule = {member["id"]: [] for member in members}
        day_count = (self.end_date - self.start_at.date()).days
        for day_offset in range(day_count + 1):
            day = self.start_at.date() + timedelta(days=day_offset)
            if day.weekday() > 5:
                continue
            slots = [datetime.combine(day, time.fromisoformat(policy.get("window_start", "10:00"))) + timedelta(hours=index) for index in range(slot_count)]
            for group_members in groups.values():
                available_slots = list(slots)
                self.rng.shuffle(available_slots)
                if len(group_members) > len(available_slots):
                    raise ValueError("break window is too short for a staff break group")
                for member, starts_at in zip(group_members, available_slots):
                    schedule[member["id"]].append({
                        "starts_at": starts_at,
                        "ends_at": starts_at + timedelta(minutes=duration),
                        "group": member.get("break_group", member["home_station_id"]),
                    })
        return schedule

    def _staff_on_break_count(self, station_id: str) -> int:
        members = [
            member for member in self.staff_config.get("staff", [])
            if self.current_station_by_staff.get(member["id"], member["home_station_id"]) == station_id
        ]
        return sum(
            1 for member in members
            if any(item["starts_at"] <= self.clock < item["ends_at"] for item in self.staff_break_schedule.get(member["id"], []))
        )

    def _shared_unit_capacity(self, group: str) -> int:
        shared_station_ids = {
            member["home_station_id"] for member in self.staff_config.get("staff", [])
            if member.get("break_group") == group
        }
        members = [
            member for member in self.staff_config.get("staff", [])
            if member.get("break_group") == group
            and self.current_station_by_staff.get(member["id"], member["home_station_id"]) in shared_station_ids
        ]
        if not members:
            return 0
        if self.overtime_mode:
            return sum(
                self._overtime_staff_by_station().get(station_id, 0)
                for station_id in shared_station_ids
            )
        on_break = sum(
            1 for member in members
            if any(item["starts_at"] <= self.clock < item["ends_at"] for item in self.staff_break_schedule[member["id"]])
        )
        return len(members) - on_break

    def _overtime_staff_by_station(self) -> Dict[str, int]:
        staffed = [station for station in self.stations.values() if station.capacity_type == "staff"]
        # Apply the agreed floor-half rule per station, with minimum coverage.
        # Count current assignments so approved cross-station moves remain
        # reflected in both the OT card and actual dispatch capacity.
        allocation = {}
        for station in staffed:
            assigned = sum(
                1 for member in self.staff_config.get("staff", [])
                if self.current_station_by_staff.get(member["id"], member["home_station_id"]) == station.station_id
            )
            if not self.staff_config.get("staff"):
                assigned = station.configured_staff_count
            allocation[station.station_id] = (
                min(assigned, max(station.minimum_coverage, assigned // 2)) if assigned else 0
            )
        return allocation

    def _has_pending_staff_work(self) -> bool:
        steps_by_id = {step.step_id: step for step in self.workflow.steps}
        for task in self.tasks.values():
            step = steps_by_id[task.step_id]
            visit = self.visits[task.visit_id]
            if step.background_only:
                continue
            if task.material_ready_at and task.material_ready_at > self.clock:
                continue
            handoff = self.workflow.batch_handoff
            if handoff and task.step_id == handoff.collect_step_id and (
                visit.specimen_ready_at is None or visit.specimen_ready_at > self.clock
            ):
                continue
            if task.status in (TaskStatus.READY, TaskStatus.QUEUED, TaskStatus.IN_SERVICE):
                return True
            if task.status == TaskStatus.BLOCKED and all(
                self.tasks[dependency_id].status == TaskStatus.COMPLETED
                for dependency_id in task.depends_on_task_ids
            ):
                return True
        return False

    def add_walk_in(self, samples_ready: bool = True) -> Visit:
        if not self._is_open(self.clock) or self.clock >= self.end_at:
            raise ValueError("walk-ins can only be added during the configured operating window")
        visit_id = self._new_visit_id()
        self.simulation_started = True
        visit = self._create_visit(
            visit_id=visit_id,
            variant=self.workflow.variant,
            arrival_mode=ArrivalMode.WALK_IN,
            booking_id=None,
            samples_ready=samples_ready,
        )
        self._dispatch()
        self._revision += 1
        return visit

    def add_booking(self, minutes_from_now: int, samples_ready: bool = True) -> Booking:
        if minutes_from_now < 1:
            raise ValueError("booking must be at least one simulation minute in the future")
        self._booking_number += 1
        self.simulation_started = True
        visit_id = self._new_visit_id()
        booking_id = "B{:04d}".format(self._booking_number)
        booking = Booking(
            booking_id=booking_id,
            visit_id=visit_id,
            variant=self.workflow.variant,
            scheduled_for=self.clock + timedelta(minutes=minutes_from_now),
        )
        if booking.scheduled_for > self.end_at or not self._is_open(booking.scheduled_for):
            raise ValueError("booking time must fall within the configured operating window")
        self.bookings[booking_id] = booking
        self.booking_samples_ready[booking_id] = samples_ready
        self._revision += 1
        return booking

    def advance(self, minutes: int = 1) -> None:
        if minutes < 1 or minutes > 240:
            raise ValueError("advance must be between 1 and 240 minutes")
        self.simulation_started = True
        previous_clock = self.clock
        for _ in range(minutes):
            if self.clock >= self.end_at and not self._has_pending_staff_tasks():
                break
            previous_minute = self.clock
            self.clock += timedelta(minutes=1)
            self._arrive_due_bookings()
            self._generate_synthetic_arrival_if_due()
            self._complete_due_tasks()
            self._complete_due_background()
            if self.overtime_mode and not self._has_pending_staff_work():
                if self.overtime_started_at:
                    self.overtime_minutes_total += int((self.clock - self.overtime_started_at).total_seconds() // 60)
                self.overtime_started_at = None
                self.overtime_mode = False
            arrived_batches = [batch for batch in self.specimen_batches_in_transit if batch["arrives_at"] <= self.clock]
            self.specimen_batches_in_transit = [batch for batch in self.specimen_batches_in_transit if batch["arrives_at"] > self.clock]
            for batch in arrived_batches:
                self._queue_specimen_analyzer_batches(batch)
            handoff = self.workflow.batch_handoff
            if handoff and self.next_specimen_pickup_at and self.clock >= self.next_specimen_pickup_at:
                self._send_specimen_tray()
                while self.next_specimen_pickup_at <= self.clock:
                    self.next_specimen_pickup_at += timedelta(minutes=handoff.pickup_interval_minutes)
            if self._is_open(self.clock) and self.clock < self.end_at:
                self._dispatch()
            elif self.clock >= self.end_at and self._has_pending_work():
                if self._has_pending_staff_work() and not self.overtime_mode:
                    self.overtime_mode = True
                    # Start overtime only when staffed work is actually eligible.
                    # Background processing can continue after closing without
                    # accruing staff overtime while downstream work is blocked.
                    self.overtime_started_at = self.clock
                    self.overtime_staff_peak_count = max(
                        self.overtime_staff_peak_count,
                        sum(self._overtime_staff_by_station().values()),
                    )
                if previous_minute < self.end_at:
                    # Send any partial specimen tray at closing.
                    self._send_specimen_tray()
                    self._flush_blood_samples()
                self._flush_blood_samples_when_collections_finish()
                self._dispatch()
        if self.clock != previous_clock:
            self._revision += 1

    def _arrive_due_bookings(self) -> None:
        for booking_id, booking in list(self.bookings.items()):
            if booking.status != BookingStatus.BOOKED or booking.scheduled_for > self.clock:
                continue
            arrived_booking = replace(booking, status=BookingStatus.ARRIVED)
            self.bookings[booking_id] = arrived_booking
            self._create_visit(
                visit_id=booking.visit_id,
                variant=booking.variant,
                arrival_mode=ArrivalMode.BOOKED,
                booking_id=booking.booking_id,
                samples_ready=self.booking_samples_ready.get(booking_id, True),
            )

    def _create_visit(
        self,
        visit_id: str,
        variant: VisitVariant,
        arrival_mode: ArrivalMode,
        booking_id: Optional[str],
        samples_ready: bool,
    ) -> Visit:
        if variant != self.workflow.variant:
            raise ValueError("no workflow template is configured for {}".format(variant.value))
        visit = Visit(
            visit_id=visit_id,
            variant=variant,
            arrival_mode=arrival_mode,
            arrived_at=self.clock,
            booking_id=booking_id,
            specimen_ready_at=self.clock if samples_ready else None,
            status=VisitStatus.IN_PROGRESS,
        )
        self.visits[visit_id] = visit

        step_task_ids = {
            step.step_id: "{}-{}".format(visit_id, step.step_id)
            for step in self.workflow.steps
        }
        for step in self.workflow.steps:
            if step.station_id not in self.stations:
                raise ValueError("workflow references unknown station {}".format(step.station_id))
            task = ServiceTask(
                task_id=step_task_ids[step.step_id],
                visit_id=visit_id,
                step_id=step.step_id,
                station_id=step.station_id,
                service_time=step.service_time,
                created_at=self.clock,
                depends_on_task_ids=tuple(step_task_ids[item] for item in step.depends_on),
            )
            self.tasks[task.task_id] = task
            visit.task_ids.append(task.task_id)
        self._release_next_task(visit)
        return visit

    def _release_next_task(self, visit: Visit, queue_counts: Optional[dict] = None) -> None:
        visit_tasks = [self.tasks[task_id] for task_id in visit.task_ids]
        if any(task.status in (TaskStatus.QUEUED, TaskStatus.IN_SERVICE) for task in visit_tasks):
            return

        # Mark every dependency-ready step as eligible before selecting the
        # next service according to the configured routing policy.
        for step in self.workflow.steps:
            task = self.tasks["{}-{}".format(visit.visit_id, step.step_id)]
            if task.status != TaskStatus.BLOCKED:
                continue
            handoff = self.workflow.batch_handoff
            if handoff and task.step_id == handoff.collect_step_id:
                if visit.specimen_ready_at is None or visit.specimen_ready_at > self.clock:
                    continue
                if task.material_ready_at is None:
                    task.material_ready_at = visit.specimen_ready_at
            if (
                handoff
                and task.step_id == handoff.release_step_id
                and task.material_ready_at is None
            ):
                continue
            blood_batch = self.workflow.blood_batch_processor
            if (
                blood_batch
                and task.step_id == blood_batch.release_step_id
                and task.material_ready_at is None
            ):
                continue
            dependencies_complete = all(
                self.tasks[dependency_id].status == TaskStatus.COMPLETED
                for dependency_id in task.depends_on_task_ids
            )
            if dependencies_complete and task.material_ready_delay_minutes and task.material_ready_at is None:
                task.material_ready_at = self.clock + timedelta(minutes=task.material_ready_delay_minutes)
            material_ready = task.material_ready_at is None or task.material_ready_at <= self.clock
            if dependencies_complete and material_ready:
                task.mark_ready(self.clock)

        ready_steps = [
            self.tasks["{}-{}".format(visit.visit_id, step.step_id)]
            for step in self.workflow.steps
            if self.tasks["{}-{}".format(visit.visit_id, step.step_id)].status == TaskStatus.READY
        ]
        staffed_candidates = [
            task for task in ready_steps
            if not next(step for step in self.workflow.steps if step.step_id == task.step_id).background_only
        ]
        if staffed_candidates:
            queue_counts = queue_counts if queue_counts is not None else self._priority_context()["queue_counts"].copy()
            queue_pressure = {}
            for task in staffed_candidates:
                station = self.stations[task.station_id]
                queue_length = queue_counts.get(task.station_id, 0)
                if station.capacity_type == "tray":
                    handoff = self.workflow.batch_handoff
                    available = max(0, handoff.capacity - self.specimen_tray_items) if handoff else 0
                else:
                    available = len(self._available_staff_for_station(task.station_id))
                queue_pressure[task.station_id] = queue_length / available if available else float("inf")
            if self.routing_policy == "fifo":
                selected = staffed_candidates[0]
            else:
                selected = self.orchestrator.choose_next_service(
                    staffed_candidates,
                    queue_pressure,
                    self.route_rng,
                )
            selected.enqueue(self.clock)
            queue_counts[selected.station_id] = queue_counts.get(selected.station_id, 0) + 1

    def _dispatch(self) -> None:
        self._priority_context_cache = None
        queue_counts = self._priority_context()["queue_counts"].copy()
        batch_release_ids = {
            processor.release_step_id
            for processor in (self.workflow.blood_batch_processor,)
            if processor is not None
        }
        if self.workflow.batch_handoff:
            batch_release_ids.add(self.workflow.batch_handoff.release_step_id)
        for visit in self.visits.values():
            for _ in range(len(visit.task_ids) + 1):
                self._release_next_task(visit, queue_counts)
                background_ready = [
                    task for task_id in visit.task_ids
                    if (task := self.tasks[task_id]).status == TaskStatus.READY
                    and next(step for step in self.workflow.steps if step.step_id == task.step_id).background_only
                    and task.step_id not in batch_release_ids
                ]
                if not background_ready:
                    break
                for task in background_ready:
                    duration = self._duration_for_task(task)
                    task.start_processing(self.clock, duration)
                    self.background_until[task.task_id] = task.processing_until

        self._priority_context_cache = None
        self._start_available_batch_machines()

        self._request_ai_advice()

        if self.auto_approve_staff_moves:
            self._apply_autonomous_staff_moves()

        shared_station_ids = {
            member["home_station_id"]
            for member in self.staff_config.get("staff", [])
            if member.get("break_group") == "radiology_imaging"
        }
        for station_id, station in self.stations.items():
            if station_id in shared_station_ids:
                continue
            active_count = sum(
                1 for task_id in self.active_until
                if self.tasks[task_id].station_id == station_id
            )
            if station.capacity_type == "tray":
                handoff = self.workflow.batch_handoff
                if handoff:
                    reserved_items = active_count * handoff.items_per_collection
                    remaining_items = handoff.capacity - self.specimen_tray_items - reserved_items
                    available = max(0, remaining_items // handoff.items_per_collection)
                else:
                    available = 0
            else:
                available = max(0, self._staff_capacity(station) - active_count)
            queued = sorted(
                (
                    task for task in self.tasks.values()
                    if task.station_id == station_id and task.status == TaskStatus.QUEUED
                ),
                key=self._queue_sort_key,
            )
            available_staff = self._available_staff_for_station(station_id) if station.capacity_type == "staff" else []
            if station.capacity_type == "staff" and self.staff_config.get("staff"):
                available = min(available, len(available_staff))
            for index, task in enumerate(queued[:available]):
                duration = self._duration_for_task(task)
                task.start_service(self.clock)
                task.actual_service_minutes = duration
                self.active_until[task.task_id] = self.clock + timedelta(minutes=duration)
                if station.capacity_type == "staff" and index < len(available_staff):
                    self.active_staff_by_task[task.task_id] = available_staff[index]

        # Radiology and Imaging are three separate rooms staffed by one
        # interchangeable unit. During breaks only two of the three people
        # remain available, and each room can still host at most one service.
        shared_capacity = self._shared_unit_capacity("radiology_imaging")
        shared_active = sum(
            1 for task_id in self.active_until
            if self.tasks[task_id].station_id in shared_station_ids
        )
        shared_queues = sorted(
            (
                task for task in self.tasks.values()
                if task.station_id in shared_station_ids and task.status == TaskStatus.QUEUED
            ),
            key=lambda task: (task.enqueued_at or task.created_at, task.task_id),
        )
        for task in shared_queues:
            room_capacity = self.stations[task.station_id].configured_staff_count
            room_active = sum(
                1 for task_id in self.active_until
                if self.tasks[task_id].station_id == task.station_id
            )
            if shared_active >= shared_capacity:
                break
            if room_active >= room_capacity:
                continue
            available_staff = self._available_staff_for_station(task.station_id)
            if self.staff_config.get("staff") and not available_staff:
                continue
            duration = self._duration_for_task(task)
            task.start_service(self.clock)
            task.actual_service_minutes = duration
            self.active_until[task.task_id] = self.clock + timedelta(minutes=duration)
            if available_staff:
                self.active_staff_by_task[task.task_id] = available_staff[0]
            shared_active += 1
        self._priority_context_cache = None

    def _complete_due_tasks(self) -> None:
        due = [task_id for task_id, finish_at in self.active_until.items() if finish_at <= self.clock]
        for task_id in due:
            task = self.tasks[task_id]
            task.complete_service(self.active_until.pop(task_id))
            self.active_staff_by_task.pop(task_id, None)
            self._record_batch_collection(task)
            self._record_blood_sample(task)
            visit = self.visits[task.visit_id]
            if task.step_id == "payment":
                self._service_ticket_number += 1
                visit.service_ticket_id = "SVC-{:04d}".format(self._service_ticket_number)

            step = next(item for item in self.workflow.steps if item.step_id == task.step_id)
            if not step.background_only and task.step_id != "specimen_dropoff":
                self._assess_specimen_readiness(visit)

            self._mark_visit_awaiting_results(visit)

    def _assess_specimen_readiness(self, visit: Visit) -> None:
        """Try readiness after each service; the third failed check makes samples ready."""
        if visit.specimen_ready_at is not None:
            return

        if self._event_rng("specimen-readiness", "{}:{}".format(visit.visit_id, visit.specimen_readiness_failures)).random() < 0.50:
            visit.specimen_ready_at = self.clock
        else:
            visit.specimen_readiness_failures += 1
            if visit.specimen_readiness_failures >= 3:
                visit.specimen_ready_at = self.clock

        if visit.specimen_ready_at is not None:
            handoff = self.workflow.batch_handoff
            if handoff:
                task = self.tasks["{}-{}".format(visit.visit_id, handoff.collect_step_id)]
                task.material_ready_at = visit.specimen_ready_at

    def _complete_due_background(self) -> None:
        active_batch_tasks = set()
        for active in (self.active_blood_batch, self.active_specimen_batch):
            if active:
                active_batch_tasks.update(active["task_ids"])
        due = [
            task_id for task_id, finish_at in self.background_until.items()
            if finish_at <= self.clock and task_id not in active_batch_tasks
        ]
        for task_id in due:
            task = self.tasks[task_id]
            task.complete_processing(self.clock)
            self.background_until.pop(task_id)
            if task.step_id == "registration_processing":
                visit = self.visits[task.visit_id]
                self._payment_ticket_number += 1
                visit.payment_ticket_id = "PAY-{:04d}".format(self._payment_ticket_number)
            self._mark_visit_awaiting_results(self.visits[task.visit_id])

        for attr in ("active_blood_batch", "active_specimen_batch"):
            active = getattr(self, attr)
            if not active or active["finishes_at"] > self.clock:
                continue
            for task_id in active["task_ids"]:
                task = self.tasks[task_id]
                task.complete_processing(self.clock)
                self.background_until.pop(task_id, None)
                self._mark_visit_awaiting_results(self.visits[task.visit_id])
            setattr(self, attr, None)

    def _start_batch(self, batch: dict, release_step_id: str, process_time, active_attr: str) -> dict:
        batch_key = ",".join(sorted(batch["visit_ids"]))
        if self.duration_mode == "minimum":
            duration = process_time.minimum_minutes
        elif self.duration_mode == "maximum":
            duration = process_time.maximum_minutes
        else:
            duration = self._event_rng("batch-duration", "{}:{}".format(release_step_id, batch_key)).randint(
                process_time.minimum_minutes, process_time.maximum_minutes
            )
        finishes_at = self.clock + timedelta(minutes=duration)
        task_ids = []
        for visit_id in batch["visit_ids"]:
            task_id = "{}-{}".format(visit_id, release_step_id)
            task = self.tasks[task_id]
            if task.material_ready_at is None:
                task.material_ready_at = self.clock
            if task.status == TaskStatus.BLOCKED:
                task.mark_ready(self.clock)
            task.start_processing(self.clock, duration)
            self.background_until[task_id] = finishes_at
            task_ids.append(task_id)
        active = {
            "task_ids": task_ids,
            "visit_ids": list(batch["visit_ids"]),
            # Blood batches count blood samples; specimen batches count tray items.
            "sample_count": batch.get("sample_count", batch.get("item_count", 0)),
            "finishes_at": finishes_at,
        }
        setattr(self, active_attr, active)
        return active

    def _start_available_batch_machines(self) -> None:
        blood = self.workflow.blood_batch_processor
        if blood and self.active_blood_batch is None and self.blood_batches_waiting:
            batch = self.blood_batches_waiting.pop(0)
            self._start_batch(batch, blood.release_step_id, blood.processing_time, "active_blood_batch")

        handoff = self.workflow.batch_handoff
        if handoff and handoff.processing_time and self.active_specimen_batch is None and self.specimen_batches_waiting:
            batch = self.specimen_batches_waiting.pop(0)
            self._start_batch(batch, handoff.release_step_id, handoff.processing_time, "active_specimen_batch")

    def _mark_visit_awaiting_results(self, visit: Visit) -> None:
        if all(self.tasks[item].status == TaskStatus.COMPLETED for item in visit.task_ids):
            visit.status = VisitStatus.AWAITING_RESULTS

    def _record_batch_collection(self, task: ServiceTask) -> None:
        handoff = self.workflow.batch_handoff
        if not handoff or task.step_id != handoff.collect_step_id:
            return

        self.specimen_tray_visits.append(task.visit_id)
        self.specimen_tray_items += handoff.items_per_collection
        if self.specimen_tray_items < handoff.capacity:
            return

        self._send_specimen_tray()

    def _queue_specimen_analyzer_batches(self, tray: dict) -> None:
        handoff = self.workflow.batch_handoff
        if not handoff:
            return
        visit_sets_per_batch = handoff.analyzer_capacity // handoff.items_per_collection
        visit_ids = tray["visit_ids"]
        for start in range(0, len(visit_ids), visit_sets_per_batch):
            batch_visits = visit_ids[start:start + visit_sets_per_batch]
            self.specimen_batches_waiting.append({
                "visit_ids": batch_visits,
                "item_count": len(batch_visits) * handoff.items_per_collection,
                "sample_count": len(batch_visits) * handoff.items_per_collection,
            })

    def _record_blood_sample(self, task: ServiceTask) -> None:
        processor = self.workflow.blood_batch_processor
        if not processor or task.step_id != processor.collect_step_id:
            return
        self.blood_samples_waiting.extend([task.visit_id] * processor.items_per_collection)
        while len(self.blood_samples_waiting) >= processor.capacity:
            visit_ids = self.blood_samples_waiting[:processor.capacity]
            del self.blood_samples_waiting[:processor.capacity]
            self.blood_batches_waiting.append({
                "visit_ids": visit_ids,
                "sample_count": len(visit_ids) * processor.items_per_collection,
            })

    def _flush_blood_samples(self) -> None:
        processor = self.workflow.blood_batch_processor
        if not processor or not self.blood_samples_waiting:
            return
        visit_ids = self.blood_samples_waiting
        self.blood_samples_waiting = []
        self.blood_batches_waiting.append({
            "visit_ids": visit_ids,
            "sample_count": len(visit_ids) * processor.items_per_collection,
        })

    def _flush_blood_samples_when_collections_finish(self) -> None:
        processor = self.workflow.blood_batch_processor
        if not processor or not self.blood_samples_waiting:
            return
        collections_remain = any(
            task.step_id == processor.collect_step_id and task.status != TaskStatus.COMPLETED
            for task in self.tasks.values()
        )
        if not collections_remain:
            self._flush_blood_samples()

    def _send_specimen_tray(self) -> None:
        handoff = self.workflow.batch_handoff
        if not handoff or self.specimen_tray_items == 0:
            return

        if self.duration_mode == "minimum":
            transport_minutes = handoff.transport_time.minimum_minutes
        elif self.duration_mode == "maximum":
            transport_minutes = handoff.transport_time.maximum_minutes
        else:
            batch_key = ",".join(sorted(self.specimen_tray_visits))
            transport_minutes = self._event_rng("tray-transport", batch_key).randint(
                handoff.transport_time.minimum_minutes, handoff.transport_time.maximum_minutes
            )
        arrives_at = self.clock + timedelta(minutes=transport_minutes)
        self.specimen_batches_in_transit.append({
            "arrives_at": arrives_at,
            "item_count": self.specimen_tray_items,
            "visit_count": len(self.specimen_tray_visits),
            "visit_ids": list(self.specimen_tray_visits),
        })
        # The full tray leaves and an empty replacement is immediately available,
        # even while this batch is travelling to the Lab.
        self.specimen_tray_items = 0
        self.specimen_tray_visits = []

    def _new_visit_id(self) -> str:
        self._visit_number += 1
        return "V{:04d}".format(self._visit_number)

    def state(self, include_forecast: bool = True) -> dict:
        stations = []
        for station_id, station in self.stations.items():
            queued = sorted(
                (
                    task for task in self.tasks.values()
                    if task.station_id == station_id and task.status == TaskStatus.QUEUED
                ),
                key=self._queue_sort_key,
            )
            in_service = [
                self.tasks[task_id]
                for task_id in self.active_until
                if self.tasks[task_id].station_id == station_id
            ]
            stations.append({
                "station_id": station.station_id,
                "name": station.name,
                "staff_count": self._staff_capacity(station),
                "regular_staff_count": station.configured_staff_count,
                "capacity_type": station.capacity_type,
                "minimum_coverage": station.minimum_coverage,
                "staffing_group_id": next((
                    member.get("break_group") for member in self.staff_config.get("staff", [])
                    if member["home_station_id"] == station_id
                ), None),
                "group_available_staff": (
                    self._shared_unit_capacity("radiology_imaging")
                    if station_id in {
                        member["home_station_id"] for member in self.staff_config.get("staff", [])
                        if member.get("break_group") == "radiology_imaging"
                    }
                    else None
                ),
                "assumption": station.assumption,
                "queue": [self._task_view(task) for task in queued],
                "in_service": [self._task_view(task) for task in in_service],
            })

        visits = []
        for visit in sorted(self.visits.values(), key=lambda item: item.arrived_at, reverse=True):
            visit_tasks = [self.tasks[item] for item in visit.task_ids]
            status_priority = (
                TaskStatus.IN_SERVICE,
                TaskStatus.QUEUED,
                TaskStatus.READY,
                TaskStatus.PROCESSING,
                TaskStatus.BLOCKED,
            )
            next_task = next((
                task for status in status_priority
                for task in visit_tasks if task.status == status
            ), None)
            visits.append({
                "visit_id": visit.visit_id,
                "variant": visit.variant.value,
                "arrival_mode": visit.arrival_mode.value,
                "arrived_at": visit.arrived_at.isoformat(timespec="minutes"),
                "status": visit.status.value,
                "ticket": visit.service_ticket_id or visit.payment_ticket_id or "Awaiting reception",
                "current_task": self._task_view(next_task) if next_task else None,
                "specimen_status": self._specimen_status(visit),
            })

        bookings = [
            {
                "booking_id": item.booking_id,
                "visit_id": item.visit_id,
                "variant": item.variant.value,
                "scheduled_for": item.scheduled_for.isoformat(timespec="minutes"),
                "status": item.status.value,
            }
            for item in sorted(self.bookings.values(), key=lambda row: row.scheduled_for)
            if item.status == BookingStatus.BOOKED
        ]
        staffed_stations = [station for station in self.stations.values() if station.capacity_type == "staff"]
        staff_total_count = len(self.staff_config.get("staff", [])) or sum(station.configured_staff_count for station in staffed_stations)
        staff_on_break_count = sum(
            1 for staff_id, items in self.staff_break_schedule.items()
            if any(item["starts_at"] <= self.clock < item["ends_at"] for item in items)
        )
        overtime_staff_required_count = self.overtime_staff_peak_count
        overtime_staff_count = overtime_staff_required_count if self.overtime_mode else 0
        staff_working_count = (
            overtime_staff_count
            if self.overtime_mode
            else max(0, staff_total_count - staff_on_break_count) if self.simulation_started and self._is_open(self.clock) else 0
        )
        advisor_state = self.model_advisor.state()
        staff_moves = self._staff_move_proposals()
        ai_move_ids = set(advisor_state.get("recommended_staff_move_ids", []))
        for move in staff_moves:
            move["ai_recommended"] = move["recommendation_id"] in ai_move_ids
        steps_by_id = {step.step_id: step for step in self.workflow.steps}
        completed_staff_tasks = [
            task for task in self.tasks.values()
            if task.status == TaskStatus.COMPLETED
            and not steps_by_id[task.step_id].background_only
            and task.enqueued_at is not None
            and task.service_started_at is not None
        ]
        wait_by_station = {}
        for task in completed_staff_tasks:
            wait_by_station.setdefault(task.station_id, []).append(
                max(0, (task.service_started_at - task.enqueued_at).total_seconds() / 60)
            )

        def wait_summary(values):
            ordered = sorted(values)
            if not ordered:
                return {"completed_tasks": 0, "mean_wait_minutes": 0, "p95_wait_minutes": 0}
            p95_index = max(0, (95 * len(ordered) + 99) // 100 - 1)
            return {
                "completed_tasks": len(ordered),
                "mean_wait_minutes": round(sum(ordered) / len(ordered), 2),
                "p95_wait_minutes": round(ordered[p95_index], 2),
            }
        evaluation = wait_summary([
            (task.service_started_at - task.enqueued_at).total_seconds() / 60
            for task in completed_staff_tasks
        ])
        evaluation["staffed_complete_visits"] = sum(
            1 for visit in self.visits.values()
            if visit.status in (VisitStatus.AWAITING_RESULTS, VisitStatus.COMPLETED)
        )
        evaluation["station_waits"] = {
            station_id: wait_summary(values) for station_id, values in wait_by_station.items()
        }
        state = {
            "clock": self.clock.isoformat(timespec="minutes"),
            "seed": self.seed,
            "window_start": self.start_at.isoformat(timespec="minutes"),
            "window_end": self.end_at.isoformat(timespec="minutes"),
            "overtime_mode": self.overtime_mode,
            "routing_policy": self.routing_policy,
            "staff_working_count": staff_working_count,
            "staff_total_count": staff_total_count,
            "staff_on_break_count": staff_on_break_count if self.simulation_started and self._is_open(self.clock) else 0,
            "staff_breaks": [
                {
                    "staff_id": staff_id,
                    "starts_at": item["starts_at"].isoformat(timespec="minutes"),
                    "ends_at": item["ends_at"].isoformat(timespec="minutes"),
                    "group": item["group"],
                    "on_break": item["starts_at"] <= self.clock < item["ends_at"],
                }
                for staff_id, day_items in sorted(self.staff_break_schedule.items())
                for item in day_items
                if item["starts_at"].date() == self.clock.date()
            ],
            "staff_moves": staff_moves,
            "auto_approve_staff_moves": self.auto_approve_staff_moves,
            "ai_advisor": advisor_state,
            "overtime_staff_count": overtime_staff_count,
            "overtime_staff_required_count": overtime_staff_required_count,
            "overtime_minutes": self.overtime_minutes_total + (
                max(0, int((self.clock - self.overtime_started_at).total_seconds() // 60))
                if self.overtime_started_at else 0
            ),
            "operating_hours": "Monday–Saturday, {}–{}".format(
                self.opens_at.strftime("%I:%M %p").lstrip("0"),
                self.closes_at.strftime("%I:%M %p").lstrip("0"),
            ),
            "is_open": self._is_open(self.clock),
            "accepting_arrivals": self._is_open(self.clock) and self.clock < self.end_at,
            "automatic_arrivals": {
                "enabled": self.automatic_arrivals_enabled,
                "generated_count": self.synthetic_arrival_count,
                "samples_ready": self.automatic_arrival_samples_ready,
                "rate_per_hour": round(self._synthetic_arrival_rate(self.clock), 1)
                if self._is_open(self.clock) and self.clock < self.end_at else None,
                "rate_range_per_hour": list(self._arrival_profile(self.clock))
                if self._is_open(self.clock) and self.clock < self.end_at else None,
                "day_type": "Saturday" if self.clock.weekday() == 5 else "Weekday",
            },
            "staffed_queue_finished": self.finished,
            "specimen_batch": self._specimen_batch_view(),
            "analyzer_machines": self._batch_analyzer_views(),
            "station_count": len(stations),
            "waiting_count": sum(len(item["queue"]) for item in stations),
            "in_service_count": sum(len(item["in_service"]) for item in stations),
            "background_processing_count": sum(1 for task in self.tasks.values() if task.status == TaskStatus.PROCESSING),
            "visit_count": len(self.visits),
            "evaluation": evaluation,
            "awaiting_results_count": sum(
                1 for item in self.visits.values() if item.status == VisitStatus.AWAITING_RESULTS
            ),
            "stations": stations,
            "background_processing": [
                self._task_view(self.tasks[task_id])
                for task_id in sorted(self.background_until, key=lambda item: self.background_until[item])
            ],
            "visits": visits,
            "bookings": bookings,
        }
        if include_forecast:
            state["queue_finish_estimate"] = self._estimate_queue_finish()
        return state

    def _specimen_status(self, visit: Visit) -> str:
        handoff = self.workflow.batch_handoff
        if not handoff:
            return "Not configured"
        ready_at = visit.specimen_ready_at
        if ready_at is None:
            return "Readiness checks: {} of 3 failed".format(visit.specimen_readiness_failures)
        if ready_at > self.clock:
            minutes = int((ready_at - self.clock).total_seconds() // 60)
            return "Fallback in {} min".format(minutes)

        dropoff = self.tasks["{}-{}".format(visit.visit_id, handoff.collect_step_id)]
        processing = self.tasks["{}-{}".format(visit.visit_id, handoff.release_step_id)]
        if dropoff.status != TaskStatus.COMPLETED:
            return "Ready for drop-off"
        if processing.status == TaskStatus.COMPLETED:
            return "Analyzed"
        if processing.status == TaskStatus.PROCESSING:
            return "Analyzer processing"
        return "In tray / transit"

    def _specimen_batch_view(self) -> Optional[dict]:
        handoff = self.workflow.batch_handoff
        if not handoff:
            return None
        arrivals = sorted(batch["arrives_at"] for batch in self.specimen_batches_in_transit)
        return {
            "items_in_tray": self.specimen_tray_items,
            "capacity": handoff.capacity,
            "analyzer_capacity": handoff.analyzer_capacity,
            "pickup_interval_minutes": handoff.pickup_interval_minutes,
            "next_pickup_at": self.next_specimen_pickup_at.isoformat(timespec="minutes") if self.next_specimen_pickup_at else None,
            "visits_in_tray": len(self.specimen_tray_visits),
            "batches_in_transit": len(arrivals),
            "items_in_transit": sum(batch["item_count"] for batch in self.specimen_batches_in_transit),
            "tray_available": True,
            "next_lab_arrival": arrivals[0].isoformat(timespec="minutes") if arrivals else None,
            "transport_minutes": "{}–{}".format(
                handoff.transport_time.minimum_minutes,
                handoff.transport_time.maximum_minutes,
            ),
        }

    def _batch_analyzer_views(self) -> List[dict]:
        views = []
        blood = self.workflow.blood_batch_processor
        if blood:
            waiting = sum(batch["sample_count"] for batch in self.blood_batches_waiting)
            views.append({
                "processor_id": blood.processor_id,
                "name": "Blood analyzer",
                "capacity": blood.capacity,
                "unit": "blood samples",
                "collecting": len(self.blood_samples_waiting) * blood.items_per_collection,
                "waiting": waiting,
                "batches_waiting": len(self.blood_batches_waiting),
                "processing": self.active_blood_batch["sample_count"] if self.active_blood_batch else 0,
                "finishes_at": self.active_blood_batch["finishes_at"].isoformat(timespec="minutes") if self.active_blood_batch else None,
                "process_time": "{}–{} min".format(blood.processing_time.minimum_minutes, blood.processing_time.maximum_minutes),
            })
        handoff = self.workflow.batch_handoff
        if handoff:
            waiting = sum(batch["item_count"] for batch in self.specimen_batches_waiting)
            in_transit = sum(batch["item_count"] for batch in self.specimen_batches_in_transit)
            in_transit_batches = sum(
                (batch["item_count"] + handoff.analyzer_capacity - 1) // handoff.analyzer_capacity
                for batch in self.specimen_batches_in_transit
            )
            views.append({
                "processor_id": "specimen_analyzer",
                "name": "Urine and stool analyzer",
                "capacity": handoff.analyzer_capacity,
                "unit": "specimens",
                "collecting": 0,
                "tray_items": self.specimen_tray_items,
                "tray_capacity": handoff.capacity,
                "waiting": waiting + in_transit,
                "batches_waiting": len(self.specimen_batches_waiting) + in_transit_batches,
                "processing": self.active_specimen_batch["sample_count"] if self.active_specimen_batch else 0,
                "finishes_at": self.active_specimen_batch["finishes_at"].isoformat(timespec="minutes") if self.active_specimen_batch else None,
                "process_time": "{}–{} min".format(handoff.processing_time.minimum_minutes, handoff.processing_time.maximum_minutes) if handoff.processing_time else "Not configured",
            })
        return views

    def _estimate_queue_finish(self) -> dict:
        if self._forecast_revision == self._revision and self._forecast_cache is not None:
            return self._forecast_cache

        background_only_by_step = {step.step_id: step.background_only for step in self.workflow.steps}
        visit_ids = {
            task.visit_id for task in self.tasks.values()
            if not background_only_by_step[task.step_id]
            and task.status not in (TaskStatus.COMPLETED, TaskStatus.CANCELLED)
        }
        if not visit_ids:
            estimate = {
                "earliest": self.clock.isoformat(timespec="minutes"),
                "latest": self.clock.isoformat(timespec="minutes"),
                "visit_count": 0,
            }
        else:
            projections = []
            overtime_projections = []
            for mode in ("minimum", "maximum"):
                projected = copy.deepcopy(self)
                projected.bookings.clear()
                projected.booking_samples_ready.clear()
                projected.duration_mode = mode
                limit = 30 * 24 * 60
                elapsed = 0
                while elapsed < limit:
                    unfinished = projected._has_pending_staff_tasks(visit_ids)
                    if not unfinished:
                        break
                    projected.advance(1)
                    elapsed += 1
                still_unfinished = projected._has_pending_staff_tasks(visit_ids)
                if still_unfinished:
                    projections.append(None)
                    overtime_projections.append(None)
                else:
                    projections.append(projected.clock)
                    overtime_projections.append(projected.overtime_minutes_total)

            if any(item is None for item in projections):
                handoff = self.workflow.batch_handoff
                batch_blocked = bool(
                    handoff
                    and self.specimen_tray_items < handoff.capacity
                    and any(
                        self.tasks["{}-{}".format(visit_id, handoff.release_step_id)].material_ready_at is None
                        for visit_id in visit_ids
                    )
                )
                estimate = {
                    "earliest": None,
                    "latest": None,
                    "overtime_earliest_minutes": None,
                    "overtime_latest_minutes": None,
                    "visit_count": len(visit_ids),
                    "blocking_reason": "waiting_for_full_tray" if batch_blocked else "beyond_horizon",
                }
            else:
                estimate = {
                    "earliest": min(projections).isoformat(timespec="minutes"),
                    "latest": max(projections).isoformat(timespec="minutes"),
                    "overtime_earliest_minutes": min(overtime_projections),
                    "overtime_latest_minutes": max(overtime_projections),
                    "visit_count": len(visit_ids),
                }

        self._forecast_revision = self._revision
        self._forecast_cache = estimate
        return estimate

    def _task_view(self, task: Optional[ServiceTask]) -> Optional[dict]:
        if task is None:
            return None
        step = next(item for item in self.workflow.steps if item.step_id == task.step_id)
        return {
            "task_id": task.task_id,
            "visit_id": task.visit_id,
            "ticket": self.visits[task.visit_id].service_ticket_id
            or self.visits[task.visit_id].payment_ticket_id
            or task.visit_id,
            "step_id": task.step_id,
            "label": step.label,
            "variant": self.visits[task.visit_id].variant.value,
            "status": task.status.value,
            "enqueued_at": task.enqueued_at.isoformat(timespec="minutes") if task.enqueued_at else None,
            "actual_service_minutes": task.actual_service_minutes,
            "processing_started_at": task.processing_started_at.isoformat(timespec="minutes") if task.processing_started_at else None,
            "processing_until": task.processing_until.isoformat(timespec="minutes") if task.processing_until else None,
            "assumption": step.assumption,
            "priority": self._priority_details(task) if task.status == TaskStatus.QUEUED else None,
            "ai_priority_reason": (
                self.model_advisor.state().get("reason_by_task", {}).get(task.task_id)
                if task.status == TaskStatus.QUEUED and self.routing_policy == "queue_aware" else None
            ),
        }
