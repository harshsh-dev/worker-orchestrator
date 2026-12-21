#!/usr/bin/env python3
"""Generates deploy/grafana/dashboards/e2e-mongo.json. Edit here, then re-run."""
import json, pathlib

DS = {"type": "prometheus", "uid": "prometheus"}
QUEUES = 'queue=~"mongo-read|api-call|mongo-write"'
panels = []

def add(panel, x, y, w, h):
    # One point per scrape; Grafana's default of 15 s hides short spikes.
    panels.append({"id": len(panels) + 1, "interval": "2s", "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h}, **panel})

def targets(pairs):
    return [{"datasource": DS, "expr": e, "legendFormat": l, "refId": chr(65 + i), "range": True} for i, (e, l) in enumerate(pairs)]

def stat(title, expr, x, unit="short", decimals=0, color="blue"):
    add({"type": "stat", "title": title, "targets": targets([(expr, "")]),
         "fieldConfig": {"defaults": {"unit": unit, "decimals": decimals, "thresholds": {"mode": "absolute", "steps": [{"color": color, "value": None}]}}, "overrides": []},
         "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "area"}}, x, 0, 4, 4)

LIMIT = {"matcher": {"id": "byRegexp", "options": "limit.*"}, "properties": [
    {"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [8, 8]}}, {"id": "custom.fillOpacity", "value": 0}]}

def graph(title, pairs, x, y, w=8, h=9, unit="short", stack=False, desc="", top=None, legend="bottom"):
    defaults = {"unit": unit, "min": 0, "custom": {"lineWidth": 2, "fillOpacity": 40 if stack else 8, "showPoints": "never",
                "stacking": {"mode": "normal" if stack else "none", "group": "A"}}}
    if top:
        defaults["max"] = top
    add({"type": "timeseries", "title": title, "description": desc, "targets": targets(pairs),
         "fieldConfig": {"defaults": defaults, "overrides": [LIMIT]},
         "options": {"legend": {"displayMode": "table", "placement": legend, "calcs": ["lastNotNull", "max"]},
                     "tooltip": {"mode": "multi", "sort": "desc"}}}, x, y, w, h)

def row(title, y):
    add({"type": "row", "title": title, "collapsed": False}, 0, y, 24, 1)

def quantile(p, metric, by=""):
    return f'histogram_quantile({p}, sum by (le{by}) (rate({metric}_bucket{{{QUEUES}}}[15s])))'

stat("Workflows completed", 'sum(wo_task_graphs_finished_total{state="succeeded"})', 0, color="green")
stat("Workflows failed", 'sum(wo_task_graphs_finished_total{state!="succeeded"}) or vector(0)', 4, color="red")
stat("Workflows / s", 'sum(rate(wo_task_graphs_finished_total[15s]))', 8, decimals=0)
stat("Blocks waiting", f'sum(wo_queue_ready{{{QUEUES}}})', 12, color="orange")
stat("Blocks running", f'sum(wo_queue_running{{{QUEUES}}})', 16)
stat("Workers up", 'count(up{job="mongo-worker"} == 1)', 20)

y = 4
row("Queues: what waits and what runs", y); y += 1
graph("Waiting per queue", [(f"wo_queue_ready{{{QUEUES}}}", "{{queue}}")], 0, y, desc="Blocks ready to run but over the queue's limit or beyond the workers' speed")
graph("Running per queue vs its limit", [(f"wo_queue_running{{{QUEUES}}}", "{{queue}}"), (f"wo_queue_max_running{{{QUEUES}}}", "limit {{queue}}")], 8, y,
      desc="Running never exceeds the limit")
graph("Blocks finished per second", [(f"sum by (queue) (rate(wo_tasks_finished_total{{{QUEUES}}}[15s]))", "{{queue}}"),
      ("sum(rate(wo_tasks_submitted_total{queue=\"mongo-read\"}[15s]))", "workflows submitted")], 16, y, unit="reqps")
y += 9
row("Worker allocation", y); y += 1
graph("Blocks running per worker", [("sum by (worker) (demo_worker_running)", "{{worker}}")], 0, y, stack=True)
graph("Blocks finished per second per worker", [("sum by (worker) (rate(demo_worker_executed_total[15s]))", "{{worker}}")], 8, y, unit="reqps", stack=True)
graph("Retries and lost leases per second", [(f"sum(rate(wo_tasks_retried_total{{{QUEUES}}}[15s]))", "retries"),
      (f"sum(rate(wo_lease_expired_total{{{QUEUES}}}[15s]))", "leases expired (worker died or stalled)")], 16, y, unit="reqps")
y += 9
row("Latency", y); y += 1
graph("Queue wait p95", [(quantile(0.95, "wo_task_queue_wait_seconds", ", queue"), "{{queue}}")], 0, y, unit="s")
graph("Block run time p95", [(quantile(0.95, "wo_task_run_seconds", ", queue"), "{{queue}}")], 8, y, unit="s")
graph("Workflow end to end", [(f'histogram_quantile({p}, sum by (le) (rate(wo_task_graph_total_seconds_bucket[15s])))', n) for p, n in ((0.5, "p50"), (0.99, "p99"))], 16, y, unit="s")
y += 9
row("Resources against their limits", y); y += 1
graph("CPU used, share of limit", [("container_cpu_cores / on(container) container_cpu_limit_cores", "{{container}}")], 0, y, w=12, h=10, unit="percentunit", legend="right")
graph("Memory used, share of limit", [("container_memory_bytes / on(container) container_memory_limit_bytes", "{{container}}")], 12, y, w=12, h=10, unit="percentunit", top=1, legend="right")
y += 10
row("Dependencies", y); y += 1
graph("Pricing API requests per second", [("sum by (result) (rate(demo_api_requests_total[15s]))", "{{result}}")], 0, y, unit="reqps", stack=True)
graph("Pricing API requests in flight", [("demo_api_in_flight", "in flight"), ('wo_queue_max_running{queue="api-call"}', "limit api-call")], 8, y,
      desc="The queue limit protects the API, whatever the backlog")
graph("PostgreSQL commit time", [(f'histogram_quantile({p}, sum by (le) (rate(wo_store_write_seconds_bucket[15s])))', n) for p, n in ((0.5, "p50"), (0.99, "p99"))], 16, y, unit="s")
y += 9
graph("Tasks held in orchestrator memory", [("wo_tasks_in_memory", "tasks")], 0, y)
graph("Changes per PostgreSQL commit", [("sum(rate(wo_store_batch_changes_sum[15s])) / sum(rate(wo_store_batch_changes_count[15s]))", "average")], 8, y)
graph("Sampled spans per second by service", [("sum by (service_name) (rate(traces_spanmetrics_calls_total[1m]))", "{{service_name}}")], 16, y, unit="reqps")

dash = {"uid": "e2e-mongo", "title": "End to end: MongoDB workflow", "tags": ["worker-orchestrator"], "timezone": "browser",
        "schemaVersion": 39, "version": 1, "refresh": "5s", "time": {"from": "now-15m", "to": "now"},
        "links": [{"title": "Jaeger traces", "type": "link", "url": "http://localhost:16686/search?service=mongo-load", "targetBlank": True, "icon": "external link"}],
        "templating": {"list": []}, "panels": panels}
out = pathlib.Path(__file__).resolve().parent.parent / "deploy/grafana/dashboards/e2e-mongo.json"
out.write_text(json.dumps(dash, indent=2) + "\n")
print(f"wrote {out} with {len(panels)} panels")
