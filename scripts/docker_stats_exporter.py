#!/usr/bin/env python3
"""Serves `docker stats` of one compose project as Prometheus metrics on 127.0.0.1:9101.

Runs on the host, so no container needs access to the Docker socket.
Usage: docker_stats_exporter.py <compose project>
"""
import json, re, subprocess, sys, threading, time
from http.server import BaseHTTPRequestHandler, HTTPServer

PROJECT = sys.argv[1]
UNITS = {"B": 1, "KB": 1e3, "MB": 1e6, "GB": 1e9, "KIB": 2**10, "MIB": 2**20, "GIB": 2**30}
page = b""

def size(text):
    number, unit = re.fullmatch(r"([\d.]+)\s*(\w+)", text.strip()).groups()
    return float(number) * UNITS[unit.upper()]

def run(*cmd):
    return subprocess.run(["docker", *cmd], capture_output=True, text=True, check=True).stdout

def collect():
    names = run("ps", "--filter", f"label=com.docker.compose.project={PROJECT}", "--format", "{{.Names}}").split()
    if not names:
        return b""
    lines = []
    for row in map(json.loads, run("stats", "--no-stream", "--format", "{{json .}}", *names).splitlines()):
        label = '{container="%s"}' % row["Name"].removeprefix(PROJECT + "-")
        used, limit = map(size, row["MemUsage"].split("/"))
        lines += [f"container_cpu_cores{label} {float(row['CPUPerc'].rstrip('%')) / 100}",
                  f"container_memory_bytes{label} {used}", f"container_memory_limit_bytes{label} {limit}"]
    for name in names:
        cpus = int(run("inspect", "-f", "{{.HostConfig.NanoCpus}}", name)) / 1e9
        if cpus:
            lines.append('container_cpu_limit_cores{container="%s"} %s' % (name.removeprefix(PROJECT + "-"), cpus))
    return ("\n".join(lines) + "\n").encode()

def loop():
    global page
    while True:
        try:
            page = collect()
        except Exception as err:  # a container may stop between the two calls
            print(err, file=sys.stderr)
        time.sleep(1)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(page)

    def log_message(self, *_):
        pass

threading.Thread(target=loop, daemon=True).start()
HTTPServer(("127.0.0.1", 9101), Handler).serve_forever()
