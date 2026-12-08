"""Local standard-library HTTP server for the lean queue simulation."""

import argparse
import json
import threading
from datetime import date, datetime, time
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from capstone.simulation.config import load_staff, load_stations, load_workflow
from capstone.simulation.engine import SimulationEngine


PROJECT_ROOT = Path(__file__).resolve().parents[2]
engine = SimulationEngine(
    workflow=load_workflow(PROJECT_ROOT / "configs" / "ape-workflow.json"),
    stations=load_stations(PROJECT_ROOT / "configs" / "stations.json"),
    staff_config=load_staff(PROJECT_ROOT / "configs" / "staff-matrix.json"),
)
engine_lock = threading.RLock()


class QueueDemoHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(PROJECT_ROOT), **kwargs)

    def log_message(self, format_string, *args):
        print("[queue-demo] {} - {}".format(self.address_string(), format_string % args))

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/":
            self.send_response(302)
            self.send_header("Location", "/src/capstone/web/index.html")
            self.end_headers()
            return
        if path == "/api/state":
            include_forecast = parse_qs(urlparse(self.path).query).get("forecast", ["1"])[0] != "0"
            with engine_lock:
                self._send_json(200, engine.state(include_forecast=include_forecast))
            return
        super().do_GET()

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            payload = self._read_json()
            with engine_lock:
                if path == "/api/walk-in":
                    visit = engine.add_walk_in(samples_ready=bool(payload.get("samples_ready", True)))
                    result = {
                        "visit_id": visit.visit_id,
                        "state": engine.state(include_forecast=False),
                        "status": "created",
                    }
                elif path == "/api/bookings":
                    minutes = int(payload.get("minutes_from_now", 30))
                    booking = engine.add_booking(
                        minutes_from_now=minutes,
                        samples_ready=bool(payload.get("samples_ready", True)),
                    )
                    result = {"booking_id": booking.booking_id, "visit_id": booking.visit_id, "status": "booked"}
                elif path == "/api/sample-cohort":
                    visits = [engine.add_walk_in(samples_ready=bool(payload.get("samples_ready", True))) for _ in range(5)]
                    result = {
                        "visit_ids": [visit.visit_id for visit in visits],
                        "state": engine.state(include_forecast=False),
                        "status": "created",
                    }
                elif path == "/api/advance":
                    minutes = int(payload.get("minutes", 1))
                    engine.advance(minutes)
                    result = {
                        "state": engine.state(include_forecast=False),
                        "status": "advanced",
                        "ended": engine.finished,
                    }
                elif path == "/api/staff-moves":
                    decision = payload.get("decision")
                    if decision not in ("approve", "decline"):
                        raise ValueError("decision must be 'approve' or 'decline'")
                    engine.review_staff_move(
                        recommendation_id=str(payload["recommendation_id"]),
                        approve=decision == "approve",
                    )
                    result = {
                        "state": engine.state(include_forecast=False),
                        "status": decision + "d",
                    }
                elif path == "/api/settings":
                    enabled = payload.get("auto_approve_staff_moves")
                    routing_policy = payload.get("routing_policy")
                    if enabled is not None:
                        if not isinstance(enabled, bool):
                            raise ValueError("auto_approve_staff_moves must be a boolean")
                        engine.set_auto_approve_staff_moves(enabled)
                    if routing_policy is not None:
                        if not isinstance(routing_policy, str):
                            raise ValueError("routing_policy must be a string")
                        engine.set_routing_policy(routing_policy)
                    if enabled is None and routing_policy is None:
                        raise ValueError("provide a routing policy or staff-move approval setting")
                    result = {
                        "state": engine.state(include_forecast=False),
                        "status": "settings_updated",
                    }
                elif path == "/api/ai-advisor":
                    enabled = payload.get("enabled")
                    if not isinstance(enabled, bool):
                        raise ValueError("enabled must be a boolean")
                    engine.set_ai_advisor_enabled(enabled)
                    result = {
                        "state": engine.state(include_forecast=False),
                        "status": "ai_advisor_updated",
                    }
                elif path == "/api/arrival-flow":
                    enabled = payload.get("enabled")
                    samples_ready = payload.get("samples_ready")
                    if not isinstance(enabled, bool):
                        raise ValueError("enabled must be a boolean")
                    if samples_ready is not None and not isinstance(samples_ready, bool):
                        raise ValueError("samples_ready must be a boolean")
                    engine.set_automatic_arrivals(enabled, samples_ready)
                    result = {
                        "state": engine.state(include_forecast=False),
                        "status": "arrival_flow_updated",
                    }
                elif path == "/api/reset":
                    if payload:
                        engine.configure_window(
                            start_at=datetime.fromisoformat(payload["start_at"]),
                            end_date=date.fromisoformat(payload["end_date"]),
                            opens_at=time.fromisoformat(payload["opens_at"]),
                            closes_at=time.fromisoformat(payload["closes_at"]),
                        )
                    else:
                        engine.reset()
                    result = {"clock": engine.clock.isoformat(timespec="minutes"), "status": "reset"}
                else:
                    self._send_json(404, {"error": "Unknown endpoint"})
                    return
            self._send_json(200, result)
        except (KeyError, ValueError, TypeError, json.JSONDecodeError) as error:
            self._send_json(400, {"error": str(error)})

    def _read_json(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length > 16_384:
            raise ValueError("request body is too large")
        raw = self.rfile.read(length) if length else b"{}"
        return json.loads(raw.decode("utf-8"))

    def _send_json(self, status, payload):
        encoded = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(encoded)


def main():
    parser = argparse.ArgumentParser(description="Run the local APE queue simulation")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), QueueDemoHandler)
    print("Queue simulation available at http://127.0.0.1:{}/".format(args.port))
    print("Synthetic data only. Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping queue simulation.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
