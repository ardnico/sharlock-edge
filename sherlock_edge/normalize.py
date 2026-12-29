"""Pure projections of validated results. No mutation of a confirmed sample."""

from .contract import STATE_FIELDS, integer


def cpu_delta(request, result, previous=None):
    """Compare with an explicit (request, result) pair from the caller."""
    reset = dict(non_idle_bp=None, quality="baseline_required", observed_state="unknown")
    if result["acquisition"] != "ok":
        return dict(reset, quality="unknown", reason=result["reason_code"])
    if previous is None:
        return reset
    old_request, old_result = previous
    if old_result["acquisition"] != "ok":
        return reset
    if any(request[k] != old_request[k] for k in ("source_id", "target_id", "scope_revision")):
        return reset
    boot = request["read_scope"]["boot_id"]
    if boot is None or boot != old_request["read_scope"]["boot_id"]:
        return reset

    old, new = old_result["records"][0], result["records"][0]
    if (old_result["clock_domain"] != result["clock_domain"]
            or old["time_quality"] != "verified" or new["time_quality"] != "verified"
            or new["observed_at"] < old_result["acquired_at"]
            or result["read_started_mono_ns"] < old_result["read_finished_mono_ns"]):
        return dict(reset, reason="clock_discontinuous")
    prior, current = old["payload"], new["payload"]
    if prior["cpu_set"] != current["cpu_set"]:
        return reset
    diff = [b - a for a, b in zip(prior["counters"], current["counters"], strict=True)]
    if min(diff) < 0:
        return dict(reset, reason="counter_regressed")
    total = sum(diff)
    if not total:
        return reset
    busy = total - diff[3] - diff[4]
    return dict(total_delta_ticks=total, non_idle_delta_ticks=busy,
                non_idle_bp=busy * 10000 // total, quality="usable",
                inputs=[old_request["request_id"], request["request_id"]],
                calculation_version=1)


def memory_estimate(result):
    if result["acquisition"] != "ok":
        return dict(used_estimate_bytes=None, quality="unknown", observed_state="unknown")
    data = result["records"][0]["payload"]
    return dict(**data, used_estimate_bytes=data["total_bytes"] - data["available_bytes"],
                quality="usable", inputs=[result["request_id"]], calculation_version=1)


def service_state(result):
    if result["acquisition"] != "ok":
        return "unknown"
    row = result["records"][0]
    if row["time_quality"] != "verified":
        return "unknown"
    values = tuple(row["payload"][field] for field in STATE_FIELDS)
    return {
        ("loaded", "active", "running"): "normal",
        ("loaded", "failed", "failed"): "abnormal",
    }.get(values, "unknown")


def current_state(last_state, age_ms, freshness_limit_ms, *, comparable, latest_ok):
    """Caller supplies the last confirmed decision, never an inferred sample."""
    if not comparable or age_ms is None:
        return "unknown"
    if integer(age_ms) > integer(freshness_limit_ms):
        return "stale"
    return last_state if latest_ok else "unknown"


def service_view(result, last_confirmed, age_ms, freshness_limit_ms, *, comparable):
    """A tentative view cannot promote or erase confirmed evidence."""
    if result["acquisition"] == "ok":
        state = service_state(result) if comparable else "unknown"
    else:
        state = current_state(last_confirmed, age_ms, freshness_limit_ms,
                              comparable=comparable, latest_ok=False)
    return dict(last_confirmed=last_confirmed, observed_state=state)
