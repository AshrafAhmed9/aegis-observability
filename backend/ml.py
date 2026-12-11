"""
The machine-learning part. A gradient-boosted model watches for early signs
that a service is about to fail.

It runs in "shadow mode": its predictions are recorded and checked against
what really happens, but it never decides the root cause. That is rca.py's job.
"""

import joblib

FEATURE_NAMES = ["warning_count", "error_count", "seconds_since_last_event", "degraded_services_count"]

# The model is only trained on these three services. "api" only ever shows up
# as a victim of someone else's failure, never as an example of its own, so
# any score for "api" would be a guess about something the model never saw.
TRAINED_SERVICES = {"cache", "queue", "database"}

# A service counts as "high risk" when the model's score is at least this.
RISK_THRESHOLD = 0.5


def extract_features(prior_events, current_event):
    """Turns one event into 4 numbers the model can read, using only events
    from before it. A live system can't see the future, so training must not
    either."""
    service = current_event["service"]
    same_service_before = [e for e in prior_events if e["service"] == service]

    warning_count = sum(1 for e in same_service_before if e["severity"] in ("WARNING", "ERROR", "CRITICAL"))
    error_count = sum(1 for e in same_service_before if e["severity"] in ("ERROR", "CRITICAL"))

    if same_service_before:
        seconds_since_last_event = current_event["timestamp"] - same_service_before[-1]["timestamp"]
    else:
        seconds_since_last_event = 0.0

    degraded_services = {e["service"] for e in prior_events if e["severity"] in ("ERROR", "CRITICAL")}

    return [warning_count, error_count, seconds_since_last_event, len(degraded_services)]


def build_training_rows(episode):
    """Turns one episode into training examples of (numbers, label).

    Label 1: the failing service's WARNING event. This is the moment the model
    should raise an alarm.
    Label 0: normal INFO events from services that stay healthy. These are
    examples of "nothing is wrong here".
    """
    events = sorted(episode["events"], key=lambda e: e["timestamp"])
    target_service = episode["root_cause_service"]
    non_failing_services = TRAINED_SERVICES - {target_service}

    rows = []
    seen = []
    for event in events:
        if event["service"] == target_service and event["severity"] == "WARNING":
            features = extract_features(seen, event)
            rows.append((features, 1))
        elif event["service"] in non_failing_services and event["severity"] == "INFO":
            features = extract_features(seen, event)
            rows.append((features, 0))
        seen.append(event)

    return rows


class FailureDetector:
    """Wraps the trained model. Give it an event's 4 numbers and it returns a
    risk score between 0 and 1. Shadow mode: the score is recorded, never
    acted on."""

    def __init__(self, model):
        self.model = model

    @classmethod
    def load(cls, model_path):
        # Returns None if train.py hasn't been run yet, so the API still works without a model.
        if not model_path.exists():
            return None
        return cls(joblib.load(model_path))

    def predict_risk(self, features):
        return self.model.predict_proba([features])[0][1]
