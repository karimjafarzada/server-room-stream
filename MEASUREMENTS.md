# Processing measurement

## Local run

The median of five runs was **0.040397 seconds for 4,320 messages**, about
**106,939 messages/s** for the Python and in-memory SQLite path. The individual
times in seconds were 0.042037, 0.040397, 0.040312, 0.041664 and 0.038513.
All five runs matched the independent Pandas calculation.

Run `python bench_local.py` to repeat this test. It starts with a fresh database
for every trial, reads the saved replay, validates each message, applies the
window rules and writes the tables in batches of up to 250. File generation,
schema creation and Pandas checks are outside the timed section.

## Full pipeline

The local run excludes Kafka, network traffic, PostgreSQL disk writes and
synchronous offset commits. It does not measure end-to-end throughput.
A Docker run is still required for that figure.

Use `python check.py --record` from the project folder with Docker running.
On success it replaces this file with the measured rate and verification
results. The unpaced producer times the first replay through the final
group commit. The duplicate replay and restart run are separate checks.
The main limits to investigate are the SQL transaction per batch, synchronous
offset commits and the final partly filled batch. The observer checks offsets
every 100 ms, which can noticeably affect a short test.
