"""Load editable workflow and station configuration files."""

import json
from pathlib import Path
from typing import Dict

from capstone.models import BatchHandoff, BatchProcessor, ServiceTimeRange, Station, VisitVariant, WorkflowStep, WorkflowTemplate


def load_workflow(path: Path) -> WorkflowTemplate:
    data = json.loads(path.read_text(encoding="utf-8"))
    steps = tuple(
        WorkflowStep(
            step_id=item["step_id"],
            label=item["label"],
            station_id=item["station_id"],
            service_time=ServiceTimeRange(item["minimum_minutes"], item["maximum_minutes"]),
            depends_on=tuple(item.get("depends_on", [])),
            requires_material_ready=item.get("requires_material_ready", False),
            background_only=item.get("background_only", False),
            assumption=item.get("service_time_assumption"),
        )
        for item in data["steps"]
    )
    return WorkflowTemplate(
        template_id=data["template_id"],
        variant=VisitVariant(data["variant"]),
        steps=steps,
        batch_handoff=(
            BatchHandoff(
                collect_step_id=batch["collect_step_id"],
                release_step_id=batch["release_step_id"],
                capacity=batch["capacity"],
                analyzer_capacity=batch["analyzer_capacity"],
                items_per_collection=batch["items_per_collection"],
                transport_time=ServiceTimeRange(
                    batch["transport_minimum_minutes"],
                    batch["transport_maximum_minutes"],
                ),
                processing_time=ServiceTimeRange(
                    batch["processing_minimum_minutes"],
                    batch["processing_maximum_minutes"],
                ),
                pickup_interval_minutes=batch.get("pickup_interval_minutes", 60),
            )
            if (batch := data.get("batch_handoff"))
            else None
        ),
        blood_batch_processor=(
            BatchProcessor(
                processor_id=batch["processor_id"],
                collect_step_id=batch["collect_step_id"],
                release_step_id=batch["release_step_id"],
                capacity=batch["capacity"],
                items_per_collection=batch["items_per_collection"],
                processing_time=ServiceTimeRange(
                    batch["processing_minimum_minutes"],
                    batch["processing_maximum_minutes"],
                ),
            )
            if (batch := data.get("blood_batch_processor"))
            else None
        ),
    )


def load_stations(path: Path) -> Dict[str, Station]:
    data = json.loads(path.read_text(encoding="utf-8"))
    result = {}
    for item in data["stations"]:
        station = Station(
            station_id=item["station_id"],
            name=item["name"],
            configured_staff_count=item["configured_staff_count"],
            minimum_coverage=item.get("minimum_coverage", 1),
            capacity_type=item.get("capacity_type", "staff"),
            assumption=item.get("assumption"),
        )
        result[station.station_id] = station
    return result


def load_staff(path: Path) -> dict:
    """Load the synthetic staff matrix and shift-break policy."""
    return json.loads(path.read_text(encoding="utf-8"))
