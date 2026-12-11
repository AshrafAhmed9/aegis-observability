"""
RCA accuracy over the 78 simulated episodes plus ML lead time on the held-out
ones. Run: python run_eval.py
"""

from pathlib import Path

import ml
import rca
import simulator
from correlator import Correlator
from train import MODEL_PATH, describe_lead_time, measure_lead_times, split_episodes


def run_episode_through_pipeline(events):
    correlator = Correlator()
    for event in events:
        correlator.add_event(event)
    sealed_traces = correlator.flush_all()
    trace_events = sealed_traces[0]  # one trace per episode
    return rca.analyze(trace_events)


def evaluate_correctness():
    episodes = simulator.generate_episodes()
    results = []
    for episode in episodes:
        result = run_episode_through_pipeline(episode["events"])
        ranked = result["ranked_root_causes"]
        predicted = ranked[0] if ranked else None
        results.append({
            "fault_name": episode["fault_name"],
            "seed": episode["seed"],
            "expected": episode["root_cause_service"],
            "predicted": predicted,
            "correct": predicted == episode["root_cause_service"],
        })
    return results


def write_scorecard(results, path):
    """Misses are listed with their seed so they can be replayed."""
    correct_count = sum(1 for r in results if r["correct"])
    total = len(results)
    lines = [
        "# Aegis Evaluation Scorecard",
        "",
        "## RCA Correctness",
        f"{correct_count}/{total} correct",
        "",
    ]
    failures = [r for r in results if not r["correct"]]
    if failures:
        lines.append("### Misses")
        for r in failures:
            lines.append(f"- {r['fault_name']} (seed {r['seed']}): expected {r['expected']}, got {r['predicted']}")
    path.write_text("\n".join(lines) + "\n")


def evaluate_lead_time():
    """(lead_times, episode_count), or None if train.py hasn't run."""
    detector = ml.FailureDetector.load(MODEL_PATH)
    if detector is None:
        return None

    _, val_episodes = split_episodes()
    leads = measure_lead_times(detector.model, val_episodes)
    return leads, len(val_episodes)


def main():
    results = evaluate_correctness()
    correct_count = sum(1 for r in results if r["correct"])
    total = len(results)
    print(f"RCA correctness: {correct_count}/{total}")

    scorecard_path = Path(__file__).resolve().parent / "scorecard.md"
    write_scorecard(results, scorecard_path)
    print(f"Wrote {scorecard_path}")

    lead_result = evaluate_lead_time()
    if lead_result is None:
        print("No trained model found -- run `python train.py` first.")
    else:
        leads, total_val = lead_result
        print(describe_lead_time(leads, total_val))


if __name__ == "__main__":
    main()
