"""Optional LiteLLM advisor for synthetic queue-ranking decisions.

No provider SDK is imported and no network call is made unless the user turns
the advisor on. All returned task IDs are checked against the submitted set.
"""

import concurrent.futures
import json
import os
import sys
import time
from typing import Dict, List, Optional


class LiteLLMTaskAdvisor:
    def __init__(self) -> None:
        self.enabled = False
        self.status = "off"
        self.model = os.getenv("CAPSTONE_AI_MODEL", "openai/gpt-4o-mini")
        self.request_count = 0
        self.prompt_tokens = 0
        self.completion_tokens = 0
        self.total_tokens = 0
        self.last_error: Optional[str] = None
        self.last_completed_at: Optional[str] = None
        self._executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="capstone-ai")
        self._future = None
        self._submitted_ids = set()
        self._submitted_move_ids = set()
        self._last_request_sim_minute = -10**9
        self._last_request_wall_time = 0.0
        self._last_request_signature = None
        self._latest_advice = None

    def set_enabled(self, enabled: bool) -> None:
        if not enabled:
            self.enabled = False
            self.status = "off"
            self._latest_advice = None
            return
        if sys.version_info < (3, 10):
            raise ValueError("The optional LiteLLM advisor requires Python 3.10 or newer.")
        if not os.getenv("OPENAI_API_KEY"):
            raise ValueError("Set OPENAI_API_KEY in the server environment before enabling the AI advisor.")
        try:
            import litellm  # noqa: F401
            import pydantic  # noqa: F401
        except ImportError as error:
            raise ValueError("Install requirements-ai.txt in the server's Python environment to enable the AI advisor.") from error
        self.enabled = True
        self.status = "ready"
        self.last_error = None

    def request(self, candidates: list, staff_moves: list, simulated_minute: int) -> None:
        self.poll()
        if not self.enabled or (not candidates and not staff_moves) or (self._future and not self._future.done()):
            return
        task_ids = [item["task_id"] for item in candidates]
        move_ids = [item["recommendation_id"] for item in staff_moves]
        signature = (tuple(sorted(task_ids)), tuple(sorted(move_ids)))
        now = time.monotonic()
        if now - self._last_request_wall_time < 8:
            return
        if simulated_minute - self._last_request_sim_minute < 15 and signature == self._last_request_signature:
            return
        self._last_request_sim_minute = simulated_minute
        self._last_request_wall_time = now
        self._last_request_signature = signature
        self._submitted_ids = set(task_ids)
        self._submitted_move_ids = set(move_ids)
        self.request_count += 1
        self.status = "thinking"
        snapshot = json.dumps({"eligible_tasks": candidates, "eligible_staff_moves": staff_moves}, separators=(",", ":"))
        self._future = self._executor.submit(self._call_model, snapshot, task_ids, move_ids)

    def _call_model(self, snapshot: str, task_ids: list, move_ids: list) -> dict:
        from litellm import completion
        from pydantic import BaseModel, Field

        class TaskReason(BaseModel):
            task_id: str = Field(description="One supplied task ID")
            reason: str = Field(description="Short explanation for the task's position")

        class QueueAdvice(BaseModel):
            ranked_task_ids: List[str] = Field(description="Every supplied task ID exactly once, in recommended dispatch order")
            task_reasons: List[TaskReason] = Field(description="One short explanation for every supplied task ID")
            recommended_staff_move_ids: List[str] = Field(description="Only staff move IDs from the supplied eligible options")

        response = completion(
            model=self.model,
            messages=[
                {
                    "role": "system",
                    "content": (
                        "You advise a synthetic multi-station workflow scheduler. Rank only the supplied task IDs. "
                        "Use waiting time, queue pressure, estimated service effort, and downstream steps unblocked. "
                        "Do not infer medical urgency or clinical facts. Never invent task or staff move IDs. "
                        "Return every supplied task ID exactly once, and select only move IDs that appear in eligible_staff_moves."
                    ),
                },
                {"role": "user", "content": "Rank eligible tasks and select helpful eligible staff moves: " + snapshot},
            ],
            response_format=QueueAdvice,
            temperature=0,
            max_tokens=1200,
            timeout=12,
        )
        message = response.choices[0].message.content
        advice = QueueAdvice.parse_raw(message)
        ranked_ids = list(advice.ranked_task_ids)
        if len(ranked_ids) != len(task_ids) or set(ranked_ids) != set(task_ids):
            raise ValueError("model response did not rank the supplied task IDs exactly once")
        reasons = {item.task_id: item.reason for item in advice.task_reasons}
        if len(reasons) != len(advice.task_reasons):
            raise ValueError("model response included duplicate task reasons")
        if set(reasons) != set(task_ids):
            raise ValueError("model response did not provide exactly one reason per task ID")
        recommended_moves = list(advice.recommended_staff_move_ids)
        if len(recommended_moves) != len(set(recommended_moves)) or set(recommended_moves) - set(move_ids):
            raise ValueError("model response included an unknown or duplicate staff move ID")
        usage = getattr(response, "usage", None)
        prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
        completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
        return {
            "ranked_task_ids": ranked_ids,
            "reason_by_task": reasons,
            "recommended_staff_move_ids": recommended_moves,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "model": getattr(response, "model", self.model),
        }

    def poll(self) -> Optional[dict]:
        if not self._future or not self._future.done():
            return self._latest_advice
        try:
            result = self._future.result()
            if (
                set(result["ranked_task_ids"]) != self._submitted_ids
                or set(result["recommended_staff_move_ids"]) - self._submitted_move_ids
            ):
                raise ValueError("stale or invalid task ordering")
            self._latest_advice = result
            self.prompt_tokens += result["prompt_tokens"]
            self.completion_tokens += result["completion_tokens"]
            self.total_tokens = self.prompt_tokens + self.completion_tokens
            self.model = result["model"] or self.model
            self.status = "active"
            self.last_completed_at = time.strftime("%Y-%m-%dT%H:%M:%S")
            self.last_error = None
        except Exception as error:
            self.status = "fallback"
            self.last_error = type(error).__name__
            self._latest_advice = None
        finally:
            self._future = None
        if not self.enabled:
            self._latest_advice = None
            self.status = "off"
        return self._latest_advice

    def state(self) -> dict:
        advice = self.poll()
        return {
            "enabled": self.enabled,
            "status": self.status,
            "model": self.model,
            "request_count": self.request_count,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
            "last_error": self.last_error,
            "last_completed_at": self.last_completed_at,
            "ranked_task_ids": advice["ranked_task_ids"] if advice else [],
            "reason_by_task": advice["reason_by_task"] if advice else {},
            "recommended_staff_move_ids": advice["recommended_staff_move_ids"] if advice else [],
        }
