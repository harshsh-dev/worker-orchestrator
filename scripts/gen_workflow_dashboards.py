#!/usr/bin/env python3
"""Generates deploy/grafana/dashboards/workflows.json (the list) and workflow.json (one
workflow: timeline, history and logs per activity). Edit here, then re-run.
The log fields come from crates/wo-server/src/history.rs; see docs/WORKFLOW_UI.md."""
import json, pathlib

DS = {"type": "loki", "uid": "loki"}
JAEGER = "http://localhost:16686"
COLORS = {"waiting": "#6E7687", "running": "blue", "retrying": "orange", "completed": "green", "succeeded": "green",
          "failed": "red", "lost": "purple", "cancelled": "yellow", "expired": "dark-orange"}
STATES = [{"type": "value", "options": {s: {"color": c, "text": s, "index": i} for i, (s, c) in enumerate(COLORS.items())}}]
# On the timeline a completed activity fades out, so its bar ends when its work does.
TIMELINE = json.loads(json.dumps(STATES))
TIMELINE[0]["options"]["completed"]["color"] = "rgba(115, 191, 105, 0.12)"
BADGE = [{"id": "mappings", "value": STATES}, {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}}]

def target(expr, ref="A", lines=1000):
    return {"datasource": DS, "expr": expr, "refId": ref, "queryType": "range", "maxLines": lines}

def panel(kind, title, x, y, w, h, targets, options=None, defaults=None, overrides=(), transforms=(), desc=""):
    return {"type": kind, "title": title, "description": desc, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": targets, "options": options or {}, "transformations": list(transforms),
            "fieldConfig": {"defaults": defaults or {}, "overrides": list(overrides)}}

def by_name(name, *props):
    return {"matcher": {"id": "byName", "options": name}, "properties": [{"id": i, "value": v} for i, v in props]}

def badge(name):
    return {"matcher": {"id": "byName", "options": name}, "properties": BADGE + [{"id": "custom.width", "value": 110}]}

LABELS = {"id": "extractFields", "options": {"source": "labels", "replace": False}}

def columns(names):
    """Keeps and renames `names` (field -> title), in order."""
    return [{"id": "filterFieldsByName", "options": {"include": {"names": list(names)}}},
            {"id": "organize", "options": {"indexByName": {n: i for i, n in enumerate(names)}, "renameByName": names}}]

def numbers(*fields):
    return {"id": "convertFieldType", "options": {"conversions": [{"targetField": f, "destinationType": "number"} for f in fields]}}

def dashboard(uid, title, panels, variables, time_from, refresh, links=()):
    for i, p in enumerate(panels, 1):
        p["id"] = i
    dash = {"uid": uid, "title": title, "tags": ["worker-orchestrator", "workflows"], "timezone": "browser", "schemaVersion": 39,
            "version": 1, "refresh": refresh, "time": {"from": time_from, "to": "now"}, "links": list(links),
            "templating": {"list": variables}, "panels": panels}
    out = pathlib.Path(__file__).resolve().parent.parent / f"deploy/grafana/dashboards/{uid}.json"
    out.write_text(json.dumps(dash, indent=2) + "\n")
    print(f"wrote {out} with {len(panels)} panels")

def textbox(name, label, value="", hide=0, desc=""):
    return {"name": name, "label": label, "type": "textbox", "query": value, "current": {"text": value, "value": value},
            "hide": hide, "description": desc}

# ---------- the list ----------
ORCH = '{service_name="wo-orchestrator"}'
MATCH = '| workflow_id=~"(?i).*${search:regex}.*" or label=~"(?i).*${search:regex}.*"'
OPEN = "/d/workflow?var-workflow=${__data.fields[\"Workflow ID\"]}&var-trace=${__data.fields.Trace}&from=${__data.fields.from}&to=${__data.fields.to}"

def count(title, state, x, color):
    return panel("stat", title, x, 0, 6, 4, [{**target(f'sum(count_over_time({ORCH} | event="workflow_finished" | state{state} [$__range])) or vector(0)'), "queryType": "instant"}],
                 {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "none"},
                 {"color": {"mode": "fixed", "fixedColor": color}, "decimals": 0})

# Fields that both log lines have get a number in the join: 1 is the submit.
LIST = {"Time 1": "Submitted", "workflow_id": "Workflow ID", "label": "Key", "task_queue 1": "Queue", "state": "State",
        "duration_ms": "Duration", "trace_id 1": "Trace", "view_from_ms": "from", "view_to_ms": "to"}
list_panels = [
    count("Succeeded", '="succeeded"', 0, "green"),
    count("Failed", '="failed"', 6, "red"),
    count("Cancelled or expired", '=~"cancelled|expired"', 12, "yellow"),
    panel("stat", "Longest", 18, 0, 6, 4, [{**target(f'max(max_over_time({ORCH} | event="workflow_finished" | unwrap duration_ms [$__range]))'), "queryType": "instant"}],
          {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value", "graphMode": "none"}, {"unit": "ms", "color": {"mode": "fixed", "fixedColor": "blue"}}),
    panel("table", "Workflows", 0, 4, 24, 20,
          [target(f'{ORCH} | event="workflow_submitted" {MATCH}', "A"), target(f'{ORCH} | event="workflow_finished"', "B", 5000)],
          {"cellHeight": "sm", "footer": {"show": False}, "sortBy": [{"displayName": "Submitted", "desc": True}]},
          {"custom": {"filterable": True}},
          [by_name("Workflow ID", ("links", [{"title": "Open workflow", "url": OPEN}]), ("custom.width", 330)),
           by_name("Trace", ("links", [{"title": "Open trace in Jaeger", "url": JAEGER + "/trace/${__value.raw}", "targetBlank": True}]), ("custom.width", 290)),
           by_name("Duration", ("unit", "ms"), ("custom.width", 110)), by_name("Submitted", ("custom.width", 190), ("unit", "time:YYYY-MM-DD HH:mm:ss.SSS")),
           {"matcher": {"id": "byName", "options": "State"}, "properties": [
               {"id": "mappings", "value": STATES + [{"type": "special", "options": {"match": "null+nan", "result": {"text": "running", "color": "blue"}}}]}, BADGE[1], {"id": "custom.width", "value": 110}]},
           by_name("from", ("custom.hidden", True)), by_name("to", ("custom.hidden", True))],
          [LABELS, {"id": "filterFieldsByName", "options": {"include": {"names": [n.removesuffix(" 1") for n in LIST]}}},
           {"id": "joinByField", "options": {"byField": "workflow_id", "mode": "outer"}},
           # Drops finished workflows that do not match the search or were submitted earlier.
           {"id": "filterByValue", "options": {"type": "include", "match": "all", "filters": [{"fieldName": "Time 1", "config": {"id": "isNotNull", "options": {}}}]}},
           *columns(LIST), numbers("Duration")], "Click a workflow ID to see its timeline and logs"),
]
# ---------- one workflow ----------
MINE = '{service_name=~".+"} | workflow_id="$workflow"'
HISTORY = f'{MINE} | scope_name="wo::history"'
# Other services know the trace, not the workflow.
LOGS = '{service_name=~".+"} | workflow_id="$workflow" or trace_id="$trace"'
ONE = '| activity=~"${activity:raw}"'
FIELDS = ["error", "order", "amount", "price", "updated", "duration_ms", "queue_wait_ms", "backoff_ms", "worker", "delay_ms"]
# The collector ends each line with what it belongs to; the page already shows that.
TEXT = '{{ regexReplaceAll " (run|workflow|trace)=[0-9a-f-]+$" __line__ "" }}'
LINE = ('| line_format `{{ if .activity }}[{{ .activity }}{{ if ne .attempt "0" }} #{{ .attempt }}{{ end }}] {{ else }}[{{ .service_name }}] {{ end }}' + TEXT
        + "".join("{{ if .%s }}  %s={{ .%s }}{{ end }}" % (f, f, f) for f in FIELDS) + "`")
detail = [
    panel("stat", "State", 0, 0, 4, 4, [target(f'{HISTORY} | event="workflow_finished"')],
          {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^state$/"}, "colorMode": "background", "graphMode": "none"},
          {"mappings": STATES, "noValue": "running", "color": {"mode": "thresholds"}, "thresholds": {"mode": "absolute", "steps": [{"color": "blue", "value": None}]}}, transforms=[LABELS]),
    panel("stat", "Duration", 4, 0, 4, 4, [target(f'{HISTORY} | event="workflow_finished"')],
          {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^duration_ms$/"}, "colorMode": "value", "graphMode": "none"},
          {"unit": "ms", "noValue": "-", "color": {"mode": "fixed", "fixedColor": "blue"}}, transforms=[LABELS, numbers("duration_ms")]),
    panel("table", "Workflow", 8, 0, 16, 4, [target(f'{HISTORY} | event="workflow_submitted"')], {"cellHeight": "sm"}, {},
          [by_name("Trace", ("links", [{"title": "Open trace in Jaeger", "url": JAEGER + "/trace/${__value.raw}", "targetBlank": True}]), ("custom.width", 290)),
           by_name("Submitted", ("unit", "time:YYYY-MM-DD HH:mm:ss.SSS"), ("custom.width", 190))],
          [LABELS, *columns({"Time": "Submitted", "label": "Key", "task_queue": "Queue", "trace_id": "Trace"})]),
    panel("state-timeline", "Timeline", 0, 4, 24, 8, [target(f'{HISTORY} | status!=""')],
          {"mergeValues": True, "showValue": "auto", "rowHeight": 0.75, "legend": {"showLegend": True, "displayMode": "list", "placement": "bottom"},
           "tooltip": {"mode": "single"}},
          {"mappings": TIMELINE, "displayName": "${__field.labels.activity}", "custom": {"fillOpacity": 85, "lineWidth": 0}},
          transforms=[LABELS, {"id": "filterFieldsByName", "options": {"include": {"names": ["Time", "activity", "status"]}}},
                      {"id": "sortBy", "options": {"sort": [{"field": "Time"}]}},
                      {"id": "partitionByValues", "options": {"fields": ["activity"], "keepFields": False, "naming": {"asLabels": True}}}],
          desc="waiting: ready, but its queue is at its limit or no worker is free"),
    panel("table", "Event history (click an activity to see only its logs)", 0, 12, 24, 10, [target(f'{HISTORY} | status!="" | line_format `{TEXT}`')], {"cellHeight": "sm"}, {},
          [by_name("Activity", ("links", [{"title": "Show only its logs", "url": "/d/workflow?${workflow:queryparam}&${trace:queryparam}&var-activity=${__value.raw}&${__url_time_range}"}]), ("custom.width", 150)),
           badge("Status"), by_name("Time", ("unit", "time:HH:mm:ss.SSS"), ("custom.width", 120)), by_name("Attempt", ("custom.width", 80), ("mappings", [{"type": "value", "options": {"0": {"text": "-"}}}])),
           by_name("Waited", ("unit", "ms"), ("custom.width", 100)), by_name("Took", ("unit", "ms"), ("custom.width", 100)),
           by_name("Event", ("custom.width", 380)), by_name("Worker", ("custom.width", 210))],
          [LABELS, numbers("duration_ms", "queue_wait_ms"), {"id": "sortBy", "options": {"sort": [{"field": "Time"}]}},
           *columns({"Time": "Time", "activity": "Activity", "attempt": "Attempt", "status": "Status", "Line": "Event",
                     "queue_wait_ms": "Waited", "duration_ms": "Took", "worker": "Worker", "error": "Error"})]),
    panel("logs", "Logs of activity: ${activity:text}", 0, 22, 24, 14, [target(f'{LOGS} {ONE} {LINE}')],
          {"showTime": True, "sortOrder": "Ascending", "enableLogDetails": True, "wrapLogMessage": True, "prettifyLogMessage": False, "showLabels": False, "dedupStrategy": "none", "displayedFields": ["___LOG_LINE_BODY___"]},
          desc="Everything logged inside the activity, including your handler's own tracing::info! lines. Open a line for all its fields and a link to its trace."),
]
BY_ID = JAEGER + "/search?service=wo-orchestrator&lookback=2d&limit=20&tags=%7B%22workflow.id%22%3A%22${workflow}%22%7D"

if __name__ == "__main__":
    dashboard("workflows", "Workflows", list_panels, [textbox("search", "Search ID or key")], "now-15m", "10s")
    dashboard("workflow", "Workflow", detail,
              [textbox("workflow", "Workflow ID"), textbox("trace", "Trace", "none", hide=2),
               {"name": "activity", "label": "Activity", "type": "custom", "query": "", "options": [], "includeAll": True, "allValue": ".*",
                "allowCustomValue": True, "current": {"text": "All", "value": "$__all"}}], "now-1h", "10s",
              [{"title": "All workflows", "type": "link", "url": "/d/workflows", "icon": "dashboard"},
               {"title": "All activities", "type": "link", "url": "/d/workflow?${workflow:queryparam}&${trace:queryparam}&var-activity=$__all&${__url_time_range}", "icon": "bolt"},
               {"title": "Find this workflow ID in Jaeger", "type": "link", "url": BY_ID, "targetBlank": True, "icon": "external link"}])
