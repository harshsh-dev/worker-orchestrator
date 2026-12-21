"""Worker for sdks/conformance/crash.py; the same exists in every language."""

import os
import sys
import time

from worker_orchestrator import Client, Worker

worker = Worker(Client.from_env(), sys.argv[1], concurrency=32)


def effect(key):
    with open(os.environ["EFFECTS"], "a") as f:
        f.write(key + "\n")
    time.sleep(float(os.environ.get("WORK_MS", "0")) / 1000)
    return key


@worker.on("load")
def load(ctx):
    return {"n": ctx.input["n"]}


@worker.on("double")
def double(ctx):
    if ctx.input.get("steps"):
        ctx.sub_block("first", effect)
        ctx.sub_block("second", effect)
    return ctx.results["load"]["n"] * 2


@worker.on("save")
def save(ctx):
    return ctx.results["double"] + 1


worker.run()
