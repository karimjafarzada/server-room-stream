# End-to-end measurement

On Windows (AMD64) with Docker Compose, 4,320 records
took **1.6112 seconds**, or **2,681.19 events/s**.
This is one fresh run using seed 42, 720 ticks, six sensors and SPEED=0. It includes
4,168 accepted readings, 108 expired events and
44 malformed messages across 180 nonempty sensor windows.
The independent Pandas calculation matched every window and both rejection sets.
A full second replay left all five data tables identical.
The forced restart after SQL commit matched the clean run.

Run "python check.py --record" from the project root to repeat the experiment.
The timer in stream/producer.py starts before reading the first replay row and
ends when the consumer group's committed offsets cover the last delivered record
in every used partition. Startup, file generation and the independent Pandas check
are excluded. The producer has no intentional delay in this run. Batch collection
(up to 250 messages or 250 ms), one serialized database transaction per batch,
synchronous offset commits and polling for completion every 100 ms all affect the
result. A larger run reduces the relative effect of the last partially filled batch.
This is a measured rate for this workload, not a sustained capacity estimate.
