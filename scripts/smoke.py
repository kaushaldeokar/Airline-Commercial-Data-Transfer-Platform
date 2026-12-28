import json
import sys
import time
import urllib.error
import urllib.request
import uuid

base = sys.argv[1].rstrip("/")
unique = uuid.uuid4().hex[:12]
route = "TST-" + unique
flight = "FLT-" + unique


def request(path, data=None):
    payload = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(base + path, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.load(response)


deadline = time.monotonic() + 180
while True:
    try:
        if request("/actuator/health")["status"] == "UP":
            break
    except (OSError, urllib.error.URLError, KeyError, ValueError):
        pass
    if time.monotonic() >= deadline:
        raise RuntimeError("API did not become healthy")
    time.sleep(2)

request("/events/searches", {"routeId": route, "travelDate": "2030-01-01", "passengers": 1})
request("/events/bookings", {"routeId": route, "flightId": flight, "bookingId": unique})
change = request("/events/schedule-changes", {
    "flightId": flight, "newDeparture": "2030-01-01T10:00:00Z", "reason": "CI smoke test"
})

while time.monotonic() < deadline:
    metrics = request("/api/conversion-metrics")
    reactions = request("/api/schedule-reactions")
    metric_found = any(m["route_id"] == route and m["searches"] == 1 and m["bookings"] == 1 for m in metrics)
    roles = {r["role"] for r in reactions if r["event_id"] == change["eventId"]}
    if metric_found and {"inventory", "pricing", "notification", "planning"}.issubset(roles):
        print("Smoke test passed for", route, flight)
        break
    time.sleep(2)
else:
    raise RuntimeError("Timed out waiting for conversion metrics and schedule reactions")
