import json
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE = "http://schema-registry:8081"
SCHEMAS = {
    "flight-search": "SearchEvent",
    "booking-created": "BookingEvent",
    "schedule-change": "ScheduleChangeEvent",
    "conversion-metrics": "ConversionMetric",
    "schedule-impact": "ScheduleImpact",
}


def request(path, data, method="POST"):
    payload = json.dumps(data).encode()
    req = urllib.request.Request(BASE + path, data=payload, method=method,
                                 headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    with urllib.request.urlopen(req, timeout=5) as response:
        return response.read()


for attempt in range(60):
    try:
        request("/config", {"compatibility": "BACKWARD"}, "PUT")
        break
    except urllib.error.HTTPError:
        raise
    except (urllib.error.URLError, TimeoutError, OSError):
        if attempt == 59:
            raise
        time.sleep(2)

for topic, name in SCHEMAS.items():
    schema = json.loads(Path("/schemas", name + ".avsc").read_text(encoding="utf-8"))
    result = request("/subjects/" + topic + "-value/versions", {"schema": json.dumps(schema)})
    print(topic, result.decode(), flush=True)
