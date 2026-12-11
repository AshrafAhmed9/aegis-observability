"""Failure predictor, shadow mode only. Scores are logged, rca.py still picks the root cause."""

import joblib

FEATURE_NAMES = ["warning_count", "error_count", "seconds_since_last_event", "degraded_services_count"]

# "api" is only ever a victim in the training data
TRAINED_SERVICES = {"cache", "queue", "database"}

RISK_THRESHOLD = 0.5


def extract_features(prior_events, current_event):
    """Features from prior events only, no lookahead."""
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
    """Label 1 is the failing service's WARNING, 0 is INFO from the healthy ones."""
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
    def __init__(self, model):
        self.model = model

    @classmethod
    def load(cls, model_path):
        # None until train.py has run
        if not model_path.exists():
            return None
        return cls(joblib.load(model_path))

    def predict_risk(self, features):
        return self.model.predict_proba([features])[0][1]
