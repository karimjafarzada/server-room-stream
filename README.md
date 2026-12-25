# Server room temperature monitor

Karim Jafar-zada · Student ID 2026200605 · Data Engineering, Project 2

Six rack sensors send one temperature reading every five seconds. The question for
each rack is how many readings arrived in time and what their average was during
each two-minute interval.

## Run

In this folder, with Docker running, use

```sh
docker compose up
```

The first run downloads the images and builds the Python services. The consumer
creates the Kafka topic and waits for a partition assignment. The producer then
saves one simulated hour to `/data/replay.jsonl`, sends it and prints the measured
rate once the consumer commits the last offsets. The producer should exit with
code 0. Leave the other services running.

In a second terminal in the same folder, check the results.

```sh
docker compose exec -T consumer python -m stream.verify
docker compose exec -T consumer python -m pytest -q
docker compose exec -T postgres psql -U postgres -d sensors -c "SELECT sensor_id, to_timestamp(window_start) AS start_utc, event_count, round(average_c::numeric,2) AS mean_c FROM sensor_windows ORDER BY window_start,sensor_id LIMIT 6"
```

The default replay contains 4,320 messages. There are 4,168 accepted readings
in 180 windows, 108 expired readings and 44 dead letters. Of the 216 readings
that arrive out of order, 108 still count. Pandas checks counts, sums, averages,
window keys and the IDs in the rejection tables directly from the file.

To send the same readings again and check that the totals stay unchanged, run

```sh
docker compose run --rm --no-deps producer
docker compose exec -T consumer python -m stream.verify
```

Use `docker compose down` to stop. The database, its randomly generated password
and the replay file each live in a named volume. No host ports are required.
The Kafka log lives in the broker container. After that container is replaced,
the producer can rebuild the stream from the same seed.

## Source and validation

[The simulator](stream/source.py) writes a JSON object per line. The outer fields
are the scheduled send time in seconds, the Kafka key and the exact payload string.
This lets a broken JSON message survive saving and loading. For example, the first
payload with seed 42 is

```json
{"event_id":"rack-01-0000000","sensor_id":"rack-01","event_time":1767225600,"temperature_c":20}
```

| Field | Meaning and validation |
| --- | --- |
| event_id | Stable ID built from the rack and tick number |
| sensor_id | Rack name, also required as the Kafka key |
| event_time | Whole Unix seconds in UTC, years 2000 through 2099 |
| temperature_c | Whole degrees Celsius from -40 through 125 |

Both IDs allow 1 to 64 ASCII letters, digits, underscores or hyphens. The parser
requires these four fields exactly once in a UTF-8 JSON object of at most 4,096
bytes. A string or a boolean cannot stand in for an integer. Invalid messages
keep their original bytes and an explanation in PostgreSQL.

The simulator reserves odd ticks as clean readings. A seeded shuffle picks
disjoint sets of even ticks to delay by 6 or 186 seconds, truncate, or replace
the temperature with the string `offline`. It never changes the original event
time to simulate delay.

| Setting | Default | Meaning |
| --- | ---: | --- |
| SEED | 42 | Random seed for readings and faults |
| TICKS | 720 | Readings per rack, even and at least 200 |
| LATE_PCT | 5 | Percentage delivered after a newer reading |
| BAD_PCT | 1 | Percentage corrupted, rounded up to a whole message |
| SPEED | 300 | Simulated seconds per real second. Use 60 for one hour per minute, 0 for no pacing |

Set these in a local `.env` file. Fault percentages are nonnegative integers
with a combined limit of 40 so clean reference ticks are available. For a new
seed, length or fault mix, use a fresh Compose project, for example
`docker compose -p room2 up`. A profile check prevents mixing datasets in one
database. Changing only the speed does not affect the data.

## Storage and delivery

The remainder of 2026200605 divided by 3 is 2. Windows are 120 seconds wide
and the allowance is 60 seconds. Each sensor has its own clock. The interval
from 00:00:00 up to 00:02:00 closes once that sensor reaches 00:03:00.
Results are visible while a window is still open.

| Table | Stored data |
| --- | --- |
| sensor_windows | Count, integer sum and mean by sensor and window start |
| sensor_clock | Highest event time seen per sensor |
| event_ledger | One ID per valid event, including expired events |
| late_events | Expired reading, original window and watermark at arrival |
| dead_letters | Source reference, raw key, raw value and error reason |
| pipeline_meta | Source settings and time policy for this database |

Kafka may deliver a message again. PostgreSQL applies its effect once by
recording the event ID in the same transaction as the results. See the
[SQL schema](sql/001_schema.sql) and [four design decisions](DESIGN.md).

## Tests and measurements

Run `python check.py --record` with Python 3.12 and Docker on the host. The
script builds an isolated Compose project, runs pytest, measures an unpaced run,
replays it, then tests a forced exit between database and Kafka commits on a
fresh database. It compares five tables row for row and cleans up its own test
stack. A successful run writes [the measurement](MEASUREMENTS.md) and saves
its log in `runtime/`. CI runs the same check after the pull request unit tests.

For unit tests without containers, install the dependencies using
`python -m pip install -r requirements.txt`, then run `python -m pytest -q`.
