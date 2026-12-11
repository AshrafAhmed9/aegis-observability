"""
Fake telemetry for api, cache, queue and database. Each episode has a known
root cause (demo traffic, training, run_eval.py). Timestamps are seconds from 0.
"""

import random

SERVICES = ["api", "cache", "queue", "database"]

# target: service that breaks first. cascade_error: what api logs afterwards.
FAULT_TYPES = {
    "redis_leak": {
        "target": "cache",
        "target_error": "redis.exceptions.ConnectionError",
        "cascade_error": "GatewayTimeout",
    },
    "queue_backlog": {
        "target": "queue",
        "target_error": "celery.exceptions.WorkerLostError",
        "cascade_error": "GatewayTimeout",
    },
    "deadlock_burst": {
        "target": "database",
        "target_error": "postgres.deadlock",
        "cascade_error": "sqlalchemy.exc.OperationalError",
    },
}

# WARNING, then backoff retries, then ERROR. The gap is the model's lead time.
# lead time is whatever falls out, not tuned (run_eval.py)
RETRY_BACKOFF_STEPS_SECONDS = [15, 30, 60, 60]
BACKOFF_JITTER_SECONDS = 15  # max random extra wait per retry


def make_event(trace_id, span_id, parent_span_id, service, timestamp, severity, error_class=None):
    return {
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": parent_span_id,
        "service": service,
        "timestamp": timestamp,
        "severity": severity,
        "error_class": error_class,
    }


class SpanCounter:
    def __init__(self):
        self.count = 0

    def next(self):
        self.count += 1
        return f"span-{self.count}"


def _emit_baseline_traffic(events, spans, trace_id, start_time):
    t = start_time
    for _ in range(3):
        for service in SERVICES:
            events.append(make_event(trace_id, spans.next(), None, service, t, "INFO"))
        t += 5.0
    return t


def _emit_target_breaking(events, spans, trace_id, start_time, fault, rng):
    warning_time = start_time + 15.0
    warning_span = spans.next()
    events.append(make_event(trace_id, warning_span, None, fault["target"], warning_time, "WARNING"))

    t = warning_time
    for step in RETRY_BACKOFF_STEPS_SECONDS:
        t += step + rng.uniform(0, BACKOFF_JITTER_SECONDS)

    error_time = t
    error_span = spans.next()
    events.append(make_event(trace_id, error_span, None, fault["target"], error_time, "ERROR", fault["target_error"]))

    return error_time, error_span, warning_time


def _emit_cascade_failure(events, spans, trace_id, start_time, parent_span_id, fault):
    # parent_span_id points at the target's ERROR span, that's rca's edge
    t = start_time
    for _ in range(4):
        t += 5.0
        events.append(
            make_event(trace_id, spans.next(), parent_span_id, "api", t, "CRITICAL", fault["cascade_error"])
        )
    return t


def generate_episode(seed, fault_name):
    """Returns (events, root_cause_service, warning_time, failure_time). Same seed, same episode."""
    rng = random.Random(seed)
    fault = FAULT_TYPES[fault_name]
    trace_id = f"{fault_name}-{seed}"
    spans = SpanCounter()
    events = []

    t = _emit_baseline_traffic(events, spans, trace_id, start_time=rng.uniform(0, 5))
    failure_time, target_error_span, warning_time = _emit_target_breaking(events, spans, trace_id, t, fault, rng)
    _emit_cascade_failure(events, spans, trace_id, failure_time, target_error_span, fault)

    return events, fault["target"], warning_time, failure_time


def generate_episodes(episodes_per_fault=26):
    """Default 26 per fault gives the 78 episodes run_eval.py grades."""
    episodes = []
    seed = 0
    for fault_name in FAULT_TYPES:
        for _ in range(episodes_per_fault):
            seed += 1
            events, root_cause_service, warning_time, failure_time = generate_episode(seed, fault_name)
            episodes.append({
                "seed": seed,
                "fault_name": fault_name,
                "events": events,
                "root_cause_service": root_cause_service,
                "warning_time": warning_time,
                "failure_time": failure_time,
            })
    return episodes
