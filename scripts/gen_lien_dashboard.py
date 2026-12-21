#!/usr/bin/env python3
"""Generates deploy/grafana/dashboards/liens.json. Edit here, then re-run."""
import json, pathlib

DS = {"type": "prometheus", "uid": "prometheus"}
QUEUES = 'queue=~"lien-.*"'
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

stat("Operations / s", "sum(rate(lien_operation_seconds_count[15s]))", 0)
stat("Waiting for their account", 'sum(wo_queue_key_blocked{queue="lien"})', 4, color="orange")
stat("CBS calls in flight", "sum(cbs_in_flight)", 8)
stat("Overlaps on one account", "sum(cbs_same_account_overlaps_total)", 12, color="red")
stat("Lock conflicts", "sum(lien_lock_conflicts_total)", 16, color="red")
stat("Workers up", 'count(up{job="lien-worker"} == 1)', 20)

y = 4
row("Operations", y); y += 1
graph("Operations finished per second", [("sum by (kind, result) (rate(lien_operation_seconds_count[15s]))", "{{kind}} {{result}}")], 0, y, unit="reqps", stack=True)
graph("From API to finished", [(f"histogram_quantile({p}, sum by (le) (rate(lien_operation_seconds_bucket[15s])))", n) for p, n in ((0.5, "p50"), (0.99, "p99"))], 8, y, unit="s",
      desc="Includes the wait behind earlier operations of the same account")
graph("Waiting", [('wo_queue_key_blocked{queue="lien"}', "behind their account"), (f"wo_queue_ready{{{QUEUES}}}", "ready, {{queue}}")], 16, y,
      desc="Behind their account: an earlier operation of the same account is not finished. Ready: over the queue's limit or the workers' speed")
y += 9
row("Blocks and the CBS", y); y += 1
graph("Blocks running", [(f"wo_queue_running{{{QUEUES}}}", "{{queue}}")], 0, y)
graph("CBS calls in flight", [("cbs_in_flight", "in flight"), ('wo_queue_max_running{queue="lien-cbs"}', "limit")], 8, y,
      desc="The queue's limit protects the CBS, whatever the backlog")
graph("CBS requests per second", [("sum by (result) (rate(cbs_requests_total[15s]))", "{{result}}")], 16, y, unit="reqps", stack=True)
y += 9
row("Safety and resources", y); y += 1
graph("Must stay at zero", [("sum(cbs_same_account_overlaps_total)", "CBS calls overlapping on one account"), ("sum(lien_lock_conflicts_total)", "account locked by another operation")], 0, y,
      desc="After a worker was killed its last calls may still run at the CBS, which refuses them if they are late")
graph("CPU used, share of limit", [("container_cpu_cores / on(container) container_cpu_limit_cores", "{{container}}")], 8, y, w=16, unit="percentunit", legend="right")

out = pathlib.Path(__file__).resolve().parent.parent / "deploy/grafana/dashboards/liens.json"
out.write_text(json.dumps({
    "uid": "liens", "title": "Lien management", "tags": ["worker-orchestrator"], "timezone": "browser", "schemaVersion": 39,
    "version": 1, "refresh": "5s", "time": {"from": "now-15m", "to": "now"}, "templating": {"list": []},
    "links": [{"title": "Workflows", "type": "link", "url": "/d/workflows", "icon": "dashboard"},
              {"title": "Jaeger traces", "type": "link", "url": "http://localhost:16686/search?service=lien-load", "targetBlank": True, "icon": "external link"}],
    "panels": panels}, indent=1) + "\n")
