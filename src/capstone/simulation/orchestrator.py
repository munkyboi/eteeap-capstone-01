"""Explainable queue scoring for the local orchestration prototype."""

from datetime import datetime


class QueueOrchestrator:
    """Rank ready station work by age, queue pressure, and downstream impact."""

    def choose_next_service(self, tasks, queue_pressure, tie_breaker):
        """Choose the least-pressured eligible station; seed-controlled ties vary the route."""
        if not tasks:
            return None
        lowest_pressure = min(queue_pressure[task.station_id] for task in tasks)
        candidates = sorted(
            (task for task in tasks if queue_pressure[task.station_id] == lowest_pressure),
            key=lambda task: task.task_id,
        )
        return tie_breaker.choice(candidates)

    def score(self, task, now: datetime, queue_length: int, staff_capacity: int, downstream_count: int) -> dict:
        enqueued_at = task.enqueued_at or task.created_at
        wait_minutes = max(0, int((now - enqueued_at).total_seconds() // 60))
        pressure_ratio = queue_length / max(1, staff_capacity)
        wait_score = min(wait_minutes, 240)
        pressure_score = round(15 * pressure_ratio)
        dependency_score = min(30, downstream_count * 10)
        score = wait_score + pressure_score + dependency_score
        reason = "{} min waiting; queue pressure {} waiting per available staff; {} downstream step(s) can be unblocked".format(
            wait_minutes,
            round(pressure_ratio, 1),
            downstream_count,
        )
        return {
            "score": score,
            "wait_minutes": wait_minutes,
            "queue_pressure": round(pressure_ratio, 2),
            "downstream_count": downstream_count,
            "reason": reason,
        }
