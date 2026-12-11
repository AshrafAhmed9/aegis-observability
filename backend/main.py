"""
FastAPI app. /simulate publishes a fake outage to Kafka; a background consumer
feeds the correlator, and closed traces get RCA plus shadow ML scoring.
"""

import asyncio
import random
from pathlib import Path

from fastapi import FastAPI
from prometheus_client import Counter, generate_latest
from starlette.responses import Response

import kafka_io
import ml
import rca
import simulator
from correlator import Correlator

ARTIFACTS_DIR = Path(__file__).resolve().parent / "artifacts"

EVENTS_INGESTED = Counter("aegis_events_ingested_total", "Telemetry events consumed from Kafka")
INCIDENTS_PROCESSED = Counter("aegis_incidents_processed_total", "Incidents fully analyzed")

app = FastAPI(title="Aegis")

correlator = Correlator()
detector = ml.FailureDetector.load(ARTIFACTS_DIR / "model.joblib")
# In memory only, newest first.
incidents = []     # root-cause results
predictions = []   # ML risk scores
MAX_KEPT = 100

# Episodes start near t=0 but the Correlator watermark only moves forward, so
# a later episode would be closed after one event. Shift each one to start
# after the previous ended.
_next_episode_start = 0.0


def handle_event(event):
    EVENTS_INGESTED.inc()
    correlator.add_event(event)
    for sealed_trace in correlator.close_finished_traces():
        process_trace(sealed_trace)


def process_trace(events):
    rca_result = rca.analyze(events)
    if not rca_result["ranked_root_causes"]:
        return  # nothing failed in this trace

    if detector is not None:
        _score_shadow_predictions(events)

    incidents.insert(0, rca_result)
    del incidents[MAX_KEPT:]
    INCIDENTS_PROCESSED.inc()


def _score_shadow_predictions(events):
    # shadow mode, rca.py still owns the root cause
    seen = []
    for event in events:
        # model never saw "api"
        if event["service"] not in ml.TRAINED_SERVICES:
            seen.append(event)
            continue

        features = ml.extract_features(seen, event)
        risk = float(detector.predict_risk(features))
        predictions.insert(0, {
            "service": event["service"],
            "severity": event["severity"],
            "risk": risk,
            "high_risk": risk >= ml.RISK_THRESHOLD,
        })
        del predictions[MAX_KEPT:]
        seen.append(event)


async def close_idle_traces_forever():
    # watermark stalls without new events, see correlator.py
    while True:
        await asyncio.sleep(2)
        for sealed_trace in correlator.close_wall_idle_traces():
            process_trace(sealed_trace)


@app.on_event("startup")
async def start_background_tasks():
    asyncio.create_task(kafka_io.consume_forever(handle_event))
    asyncio.create_task(close_idle_traces_forever())


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/simulate/{fault_name}")
async def simulate(fault_name: str):
    global _next_episode_start
    if fault_name not in simulator.FAULT_TYPES:
        return {"error": f"unknown fault_name, choose one of {list(simulator.FAULT_TYPES)}"}
    # new seed each call, a reused trace_id gets dropped as late
    seed = random.randint(0, 1_000_000)
    events, root_cause_service, _, _ = simulator.generate_episode(seed=seed, fault_name=fault_name)

    for event in events:
        event["timestamp"] += _next_episode_start
    _next_episode_start = max(event["timestamp"] for event in events) + 60

    await kafka_io.send_events(events)
    return {"status": "sent", "event_count": len(events), "expected_root_cause": root_cause_service}


@app.get("/incidents")
def list_incidents():
    return incidents


@app.get("/predictions")
def list_predictions():
    return predictions


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type="text/plain")
