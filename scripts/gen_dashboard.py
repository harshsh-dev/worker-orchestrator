#!/usr/bin/env python3
"""Generates deploy/grafana/dashboards/worker-orchestrator.json. Edit here, then re-run."""
import json, pathlib

DS = {"type": "prometheus", "uid": "prometheus"}
Q = 'queue=~"$queue"'
panels = []
_id = [0]

def pid():
    _id[0] += 1
    return _id[0]

def target(expr, legend, ref):
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref, "range": True}

def ts(title, targets, x, y, w=12, h=8, unit="short", desc="", stack=False, overrides=None):
    return {
        "id": pid(), "type": "timeseries", "title": title, "description": desc, "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [target(e, l, chr(65 + i)) for i, (e, l) in enumerate(targets)],
        "fieldConfig": {"defaults": {"unit": unit, "custom": {
            "lineWidth": 2, "fillOpacity": 10 if not stack else 40, "showPoints": "never",
            "stacking": {"mode": "normal" if stack else "none", "group": "A"}}},
            "overrides": overrides or []},
        "options": {"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull", "max"]},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
    }

def stat(title, expr, x, unit="short", desc="", thresholds=None):
    return {
        "id": pid(), "type": "stat", "title": title, "description": desc, "datasource": DS,
        "gridPos": {"x": x, "y": 0, "w": 4, "h": 4},
        "targets": [target(expr, "", "A")],
        "fieldConfig": {"defaults": {"unit": unit, "decimals": 1 if unit in ("percentunit", "s") else 0,
            "thresholds": {"mode": "absolute", "steps": thresholds or [{"color": "blue", "value": None}]}}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area"},
    }

def row(title, y):
    return {"id": pid(), "type": "row", "title": title, "collapsed": False, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}}

def q(p, metric, by="le", extra=""):
    return f'histogram_quantile({p}, sum by ({by}) (rate({metric}_bucket{{{Q}{extra}}}[1m])))'

dashed = lambda name: {"matcher": {"id": "byName", "options": name},
                       "properties": [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [10, 10]}},
                                      {"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}]}

# Top stats
panels += [
    stat("Running now", f"sum(wo_queue_running{{{Q}}})", 0, desc="Executions holding a permit"),
    stat("Concurrency limit", f"sum(wo_queue_max_running{{{Q}}})", 4),
    stat("Waiting", f"sum(wo_queue_ready{{{Q}}}) + sum(wo_queue_key_blocked{{{Q}}}) + sum(wo_queue_retry_wait{{{Q}}})", 8,
         desc="Ready + blocked behind key + retry backoff",
         thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1000}, {"color": "red", "value": 10000}]),
    stat("Submitted / s", f"sum(rate(wo_tasks_submitted_total{{{Q}}}[1m]))", 12, unit="reqps"),
    stat("Success ratio (5m)", f'sum(rate(wo_tasks_finished_total{{{Q},state="succeeded"}}[5m])) / sum(rate(wo_tasks_finished_total{{{Q}}}[5m]))', 16,
         unit="percentunit", thresholds=[{"color": "red", "value": None}, {"color": "orange", "value": 0.9}, {"color": "green", "value": 0.97}]),
    stat("Queue wait p99", q(0.99, "wo_task_queue_wait_seconds"), 20, unit="s",
         thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}, {"color": "red", "value": 5}]),
]
y = 4
panels.append(row("Capacity and queues", y)); y += 1
panels += [
    ts("Running vs concurrency limit", [
        (f"sum by (queue) (wo_queue_running{{{Q}}})", "running {{queue}}"),
        (f"sum by (queue) (wo_queue_max_running{{{Q}}})", "limit {{queue}}"),
    ], 0, y, desc="Running never exceeds the limit; the rest wait", overrides=[
        {"matcher": {"id": "byRegexp", "options": "limit.*"},
         "properties": [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [10, 10]}},
                        {"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}, {"id": "custom.fillOpacity", "value": 0}]}]),
    ts("Waiting tasks by reason", [
        (f"sum(wo_queue_ready{{{Q}}})", "ready (waiting for a permit)"),
        (f"sum(wo_queue_key_blocked{{{Q}}})", "blocked behind concurrency key"),
        (f"sum(wo_queue_retry_wait{{{Q}}})", "retry backoff"),
    ], 12, y, stack=True),
]
y += 8
panels.append(row("Throughput and outcomes", y)); y += 1
panels += [
    ts("Submitted, started, finished per second", [
        (f"sum(rate(wo_tasks_submitted_total{{{Q}}}[1m]))", "submitted"),
        (f"sum(rate(wo_tasks_started_total{{{Q}}}[1m]))", "started"),
        (f"sum(rate(wo_tasks_finished_total{{{Q}}}[1m]))", "finished"),
    ], 0, y, unit="reqps"),
    ts("Finished per second by state", [
        (f"sum by (state) (rate(wo_tasks_finished_total{{{Q}}}[1m]))", "{{state}}"),
    ], 12, y, unit="reqps", stack=True),
]
y += 8
panels += [
    ts("Retries, lease expiries, permanent failures", [
        (f"sum(rate(wo_tasks_retried_total{{{Q}}}[1m]))", "retries"),
        (f"sum(rate(wo_lease_expired_total{{{Q}}}[1m]))", "lease expiries"),
        (f'sum(rate(wo_tasks_finished_total{{{Q},state=~"failed|expired"}}[1m]))', "failed or expired (dead-lettered)"),
    ], 0, y, unit="reqps"),
    ts("Worker polls per second", [
        (f"sum by (result) (rate(wo_worker_polls_total{{{Q}}}[1m]))", "{{result}}"),
    ], 12, y, unit="reqps", desc="'empty' = long-poll returned with no work"),
]
y += 8
panels.append(row("Latency", y)); y += 1
panels += [
    ts("Queue wait (ready to started)", [
        (q(0.5, "wo_task_queue_wait_seconds"), "p50"),
        (q(0.95, "wo_task_queue_wait_seconds"), "p95"),
        (q(0.99, "wo_task_queue_wait_seconds"), "p99"),
    ], 0, y, w=8, unit="s", desc="Grows when running hits the limit"),
    ts("Execution time", [
        (q(0.5, "wo_task_run_seconds"), "p50"),
        (q(0.95, "wo_task_run_seconds"), "p95"),
        (q(0.99, "wo_task_run_seconds"), "p99"),
    ], 8, y, w=8, unit="s"),
    ts("End to end (submit to finished), p95 by state", [
        (q(0.95, "wo_task_total_seconds", by="le, state"), "{{state}}"),
    ], 16, y, w=8, unit="s"),
]
y += 8
panels.append(row("From traces (OpenTelemetry span metrics)", y)); y += 1
panels += [
    ts("Span rate by service and operation", [
        ('sum by (service_name, span_name) (rate(traces_spanmetrics_calls_total{span_name!~"POST /v1/workers/poll"}[2m]))', "{{service_name}} {{span_name}}"),
    ], 0, y, unit="reqps"),
    ts("Span p95 duration by service and operation", [
        ('histogram_quantile(0.95, sum by (le, service_name, span_name) (rate(traces_spanmetrics_duration_milliseconds_bucket{span_name!~"POST /v1/workers/poll"}[2m])))', "{{service_name}} {{span_name}}"),
    ], 12, y, unit="ms"),
]
y += 8
panels.append(row("Durable store (PostgreSQL)", y)); y += 1
panels += [
    ts("Store commits per second", [
        ('sum by (result) (rate(wo_store_writes_total[1m]))', "{{result}}"),
    ], 0, y, w=8, unit="reqps", desc="One commit carries many task changes (group commit). 'error' means the store is unreachable; the writer retries"),
    ts("Store commit time", [
        ('histogram_quantile(0.5, sum by (le) (rate(wo_store_write_seconds_bucket[1m])))', "p50"),
        ('histogram_quantile(0.99, sum by (le) (rate(wo_store_write_seconds_bucket[1m])))', "p99"),
    ], 8, y, w=8, unit="s", desc="Submit, complete and cancel reply only after their commit"),
    ts("Changes per commit", [
        ('sum(rate(wo_store_batch_changes_sum[1m])) / sum(rate(wo_store_batch_changes_count[1m]))', "average"),
        ('histogram_quantile(0.99, sum by (le) (rate(wo_store_batch_changes_bucket[1m])))', "p99"),
    ], 16, y, w=8, desc="Grows under load: the writer batches whatever queued up during the last commit"),
]
y += 8
panels.append(row("Multi-block tasks and sub-blocks", y)); y += 1
panels += [
    ts("Multi-block tasks finished per second", [
        ('sum by (state) (rate(wo_task_graphs_finished_total[1m]))', "{{state}}"),
    ], 0, y, w=8, unit="reqps", stack=True,
       desc="Tasks with a plan. Their blocks also count as executions in the panels above"),
    ts("Multi-block task end to end", [
        ('histogram_quantile(0.5, sum by (le) (rate(wo_task_graph_total_seconds_bucket{state="succeeded"}[1m])))', "p50"),
        ('histogram_quantile(0.99, sum by (le) (rate(wo_task_graph_total_seconds_bucket{state="succeeded"}[1m])))', "p99"),
    ], 8, y, w=8, unit="s", desc="Submit to last block finished, succeeded tasks"),
    ts("Sub-block checkpoints per second", [
        (f'sum by (queue) (rate(wo_checkpoints_total{{{Q}}}[1m]))', "{{queue}}"),
    ], 16, y, w=8, unit="reqps", desc="Each is a durable write; a retried block resumes after its last checkpoint"),
]
y += 8
panels.append(ts("Tasks held in orchestrator memory", [("wo_tasks_in_memory", "tasks")], 0, y, w=24, h=6,
                 desc="Includes finished tasks within retention"))

dash = {
    "uid": "worker-orchestrator", "title": "Worker Orchestrator", "tags": ["worker-orchestrator"],
    "timezone": "browser", "schemaVersion": 39, "version": 1, "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "links": [{"title": "Jaeger traces", "type": "link", "url": "http://localhost:16686/search?service=wo-orchestrator", "targetBlank": True, "icon": "external link"}],
    "templating": {"list": [{
        "name": "queue", "label": "Queue", "type": "query", "datasource": DS,
        "query": {"query": "label_values(wo_queue_max_running, queue)", "refId": "q"},
        "definition": "label_values(wo_queue_max_running, queue)",
        "includeAll": True, "multi": True, "allValue": ".*",
        "current": {"selected": True, "text": "All", "value": "$__all"}, "refresh": 2}]},
    "panels": panels,
}
out = pathlib.Path(__file__).resolve().parent.parent / "deploy/grafana/dashboards/worker-orchestrator.json"
out.write_text(json.dumps(dash, indent=2) + "\n")
print(f"wrote {out} with {len(panels)} panels")
