"""
Root-cause analysis for one trace. Service graph from parent_span_id links,
failed services ordered by Kahn's algorithm so uncaused ones come first.
"""

SEVERITY_RANK = {"INFO": 0, "WARNING": 1, "ERROR": 2, "CRITICAL": 3}


def _is_degraded(node):
    """Worst event was ERROR or CRITICAL."""
    return SEVERITY_RANK[node["max_severity"]] >= SEVERITY_RANK["ERROR"]


def build_graph(events):
    """nodes: service -> {max_severity, first_error_time}. edges: {(cause, effect)}."""
    nodes = {}
    for event in events:
        service = event["service"]
        if service not in nodes:
            nodes[service] = {"max_severity": "INFO", "first_error_time": None}
        _update_node(nodes[service], event)

    # span id -> owning service
    span_to_service = {event["span_id"]: event["service"] for event in events}
    edges = _build_edges(events, span_to_service)

    return nodes, edges


def _update_node(node, event):
    severity = event["severity"]
    if SEVERITY_RANK[severity] > SEVERITY_RANK[node["max_severity"]]:
        node["max_severity"] = severity
    if severity in ("ERROR", "CRITICAL") and node["first_error_time"] is None:
        node["first_error_time"] = event["timestamp"]


def _build_edges(events, span_to_service):
    """(cause, effect) for each event whose parent span is in another service."""
    edges = set()
    for event in events:
        parent_span_id = event.get("parent_span_id")
        if not parent_span_id or parent_span_id not in span_to_service:
            continue
        cause_service = span_to_service[parent_span_id]
        effect_service = event["service"]
        if cause_service != effect_service:
            edges.add((cause_service, effect_service))
    return edges


def rank_root_causes(nodes, edges):
    degraded = [service for service, node in nodes.items() if _is_degraded(node)]

    if len(degraded) <= 1:
        return degraded

    # ignore edges touching healthy services
    relevant_edges = [(cause, effect) for cause, effect in edges if cause in degraded and effect in degraded]

    if not relevant_edges:
        # no links, earliest error wins
        return sorted(degraded, key=lambda service: nodes[service]["first_error_time"] or float("inf"))

    return _kahn_topological_order(degraded, relevant_edges)


def _kahn_topological_order(degraded, relevant_edges):
    in_degree = {service: 0 for service in degraded}
    effects_of = {service: [] for service in degraded}
    for cause, effect in relevant_edges:
        in_degree[effect] += 1
        effects_of[cause].append(effect)

    ordered = []
    queue = sorted(service for service in degraded if in_degree[service] == 0)
    while queue:
        queue.sort()  # alphabetical so ties are stable
        current = queue.pop(0)
        ordered.append(current)
        for effect in effects_of[current]:
            in_degree[effect] -= 1
            if in_degree[effect] == 0:
                queue.append(effect)

    # cycle, no way to order them, so all count as root causes
    leftover = sorted(service for service in degraded if service not in ordered)
    return leftover + ordered


def analyze(events):
    """Empty ranked_root_causes means nothing failed."""
    nodes, edges = build_graph(events)
    return {
        "nodes": nodes,
        "edges": edges,
        "ranked_root_causes": rank_root_causes(nodes, edges),
    }
