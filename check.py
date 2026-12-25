"""One-command integration check. Only the host's Python and Docker Compose are needed."""
import argparse
import json
import os
import platform
import subprocess
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "runtime"
TABLES = ("sensor_clock", "event_ledger", "sensor_windows", "late_events", "dead_letters")


def report(result, crash_verified):
    return f"""# End-to-end measurement

On {platform.system()} ({platform.machine()}) with Docker Compose, {result['records']:,} records
took **{result['seconds']:.4f} seconds**, or **{result['events_per_second']:,.2f} events/s**.
This is one fresh run using seed 42, 720 ticks, six sensors and SPEED=0. It includes
{result['accepted']:,} accepted readings, {result['late']} expired events and
{result['bad']} malformed messages across {result['windows']} nonempty sensor windows.
The independent Pandas calculation matched every window and both rejection sets.
A full second replay left all five data tables identical.
{"The forced restart after SQL commit matched the clean run." if crash_verified else ""}

Run "python check.py --record" from the project root to repeat the experiment.
The timer in stream/producer.py starts before reading the first replay row and
ends when the consumer group's committed offsets cover the last delivered record
in every used partition. Startup, file generation and the independent Pandas check
are excluded. The producer has no intentional delay in this run. Batch collection
(up to 250 messages or 250 ms), one serialized database transaction per batch,
synchronous offset commits and polling for completion every 100 ms all affect the
result. A larger run reduces the relative effect of the last partially filled batch.
This is a measured rate for this workload, not a sustained capacity estimate.
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--record", action="store_true", help="write MEASUREMENTS.md after success")
    parser.add_argument("--quick", action="store_true", help="skip the separate crash experiment")
    args = parser.parse_args()
    project = "p2test-" + uuid.uuid4().hex[:12]
    env = dict(os.environ, SPEED="0", SEED="42", TICKS="720", LATE_PCT="5", BAD_PCT="1")
    OUT.mkdir(exist_ok=True)
    log_path = OUT / "integration.log"

    def echo(text):
        print(text, flush=True)
        with log_path.open("a", encoding="utf-8") as out:
            out.write(text + "\n")

    def compose(*parts, quiet=False, timeout=360):
        cmd = ["docker", "compose", "-f", str(ROOT / "compose.yaml"), "-p", project, *parts]
        echo(">> docker compose " + " ".join(parts[:6]))
        result = subprocess.run(cmd, cwd=ROOT, env=env, text=True, encoding="utf-8",
                                errors="replace", capture_output=True, timeout=timeout)
        if result.stderr:
            echo(result.stderr[-3500:].rstrip())
        if (not quiet or result.returncode) and result.stdout:
            echo(result.stdout[-3500:].rstrip())
        if result.returncode:
            raise RuntimeError(f"Docker Compose {parts[0]} failed with code {result.returncode}")
        return result.stdout

    def replay():
        compose("run", "--rm", "--no-deps", "producer")
        out = compose("exec", "-T", "consumer", "python", "-m", "stream.verify")
        result = json.loads(out[out.index("{"):])
        if [result[k] for k in ("records", "accepted", "windows", "late", "bad")] != [
                4320, 4168, 180, 108, 44]:
            raise AssertionError("Unexpected default counts")
        sql = " ".join(f"SELECT row_to_json(t)::text FROM {table} t ORDER BY 1;"
                       for table in TABLES)
        snapshot = compose("exec", "-T", "postgres", "psql", "-X", "-At",
                           "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "sensors",
                           "-c", sql, quiet=True)
        if not snapshot.strip():
            raise AssertionError("Empty database snapshot")
        return result, snapshot

    log_path.write_text("", encoding="utf-8")
    echo(f"Starting disposable Compose project {project}. Build can take a few minutes.")
    compose("config", "--quiet")
    compose("build", "consumer", "producer", timeout=1200)
    try:
        compose("up", "-d", "--wait", "--wait-timeout", "180", "consumer")
        compose("exec", "-T", "consumer", "python", "-m", "pytest", "-q")
        result, clean = replay()
        _, second = replay()
        if clean != second:
            raise AssertionError("Tables changed on duplicate replay")
        echo("PASS: full replay preserved all data tables")
        if not args.quick:
            # Only delete the randomly named, disposable test stack created here.
            compose("down", "--volumes")
            compose("up", "-d", "--wait", "--wait-timeout", "180", "consumer")
            compose("exec", "-T", "consumer", "touch", "/tmp/crash-after-db")
            _, restarted = replay()
            logs = compose("logs", "--no-color", "consumer")
            if "TEST: database committed" not in logs or clean != restarted:
                raise AssertionError("Crash experiment did not match the clean database")
            echo("PASS: forced restart before offset commit matched the clean database")
        result["crash_verified"] = not args.quick
        (OUT / "integration.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        if args.record:
            (ROOT / "MEASUREMENTS.md").write_text(report(result, not args.quick), encoding="utf-8")
        echo(f"PASS: {result['events_per_second']} events/s (first clean run)")
    except Exception:
        compose("logs", "--tail", "35", "--no-color")
        raise
    finally:
        compose("down", "--volumes", "--rmi", "local")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.SubprocessError, AssertionError) as e:
        print(f"Check failed: {e}", file=sys.stderr)
        raise SystemExit(1)
