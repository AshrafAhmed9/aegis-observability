"""
Buffers events per trace_id. A trace closes once the watermark (newest event
time minus grace) is well past its last event.

The watermark only moves on new events, so the final trace would sit open
forever. close_wall_idle_traces is the backstop for that.
"""

import time

WATERMARK_GRACE_SECONDS = 10   # watermark lag, for late arrivals
IDLE_GAP_SECONDS = 15          # close when the watermark is this far past the trace's newest event
# Simulated episodes run up to ~280s (simulator.py). Keep this above that.
MAX_TRACE_SECONDS = 320        # hard cap on trace length
WALL_IDLE_SECONDS = 10         # wall-clock silence before force-closing


class TraceBuffer:
    def __init__(self):
        self.events = []
        self.first_event_time = None
        self.last_event_time = None
        self.last_touched_wall = time.monotonic()

    def add(self, event):
        self.events.append(event)
        timestamp = event["timestamp"]
        if self.first_event_time is None or timestamp < self.first_event_time:
            self.first_event_time = timestamp
        if self.last_event_time is None or timestamp > self.last_event_time:
            self.last_event_time = timestamp
        self.last_touched_wall = time.monotonic()


class Correlator:
    def __init__(self):
        self.open_traces = {}
        self.closed_trace_ids = set()
        self.watermark = 0.0

    def add_event(self, event):
        trace_id = event["trace_id"]
        if trace_id in self.closed_trace_ids:
            # trace already closed, too late
            return

        if trace_id not in self.open_traces:
            self.open_traces[trace_id] = TraceBuffer()
        self.open_traces[trace_id].add(event)

        self._advance_watermark(event["timestamp"])

    def _advance_watermark(self, event_timestamp):
        # late events can't pull it back
        candidate = event_timestamp - WATERMARK_GRACE_SECONDS
        if candidate > self.watermark:
            self.watermark = candidate

    def close_finished_traces(self):
        """Returns time-sorted event lists for traces that just closed."""
        sealed = []
        for trace_id in list(self.open_traces.keys()):
            buffer = self.open_traces[trace_id]
            if self._is_finished(buffer):
                sealed.append(self._seal(trace_id))
        return sealed

    def _is_finished(self, buffer):
        idle_time = self.watermark - buffer.last_event_time
        trace_age = buffer.last_event_time - buffer.first_event_time
        return idle_time >= IDLE_GAP_SECONDS or trace_age >= MAX_TRACE_SECONDS

    def _seal(self, trace_id):
        buffer = self.open_traces.pop(trace_id)
        self.closed_trace_ids.add(trace_id)
        return sorted(buffer.events, key=lambda event: event["timestamp"])

    def flush_all(self):
        """Closes everything still open."""
        remaining_ids = list(self.open_traces.keys())
        return [self._seal(trace_id) for trace_id in remaining_ids]

    def close_wall_idle_traces(self):
        """Backstop for when the watermark stalls."""
        sealed = []
        now = time.monotonic()
        for trace_id in list(self.open_traces.keys()):
            buffer = self.open_traces[trace_id]
            if now - buffer.last_touched_wall >= WALL_IDLE_SECONDS:
                sealed.append(self._seal(trace_id))
        return sealed
