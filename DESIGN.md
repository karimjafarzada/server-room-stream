# Design decisions

## 1. Why three partitions and a sensor key?

There are six racks. Three partitions leave room to try three consumers later
and keep the local broker small. The current run uses one consumer. Hashing
can put several racks on the same partition, so there is no assumption of an
even split.

The producer uses the sensor ID as the key and keeps idempotent delivery
enabled. A rack stays on one partition while the partition count and partitioner
stay fixed. Offsets preserve send order for that rack. A delayed reading can
still have an earlier event time. No ordering between racks is needed.

[Partition count](stream/config.py#L10) · [Topic creation](stream/consumer.py#L25) ·
[Producer settings](stream/producer.py#L34) · [Message key](stream/producer.py#L57)

## 2. What if the consumer stops just after the SQL commit?

Suppose the batch ends at offset 17. PostgreSQL commits the updated windows
and the event IDs together. If the process stops before it commits offset 18
to Kafka, the next consumer can receive that batch again. The ledger lookup
at [sink.py, lines 44 to 46](stream/sink.py#L44-L46) removes previously recorded
IDs **before** updating the clock or count. An upsert alone would still allow an
old temperature to be added twice.

The transaction also covers expired records, clocks and dead letters. A malformed
message may have no event ID, so the stable replay line is its identifier. If
that header is absent the fallback is topic, partition and offset. A failure
before the SQL commit rolls the whole batch back.

[Transaction and offset commit](stream/consumer.py#L55-L64) ·
[Ledger insert](stream/sink.py#L55) · [Window upsert](stream/sink.py#L85) ·
[Restart experiment](check.py)

## 3. When does a window close?

The start is the event time rounded down to a multiple of 120 seconds.
The end is exclusive. The watermark is the highest valid timestamp already
seen for the same rack minus 60 seconds. A window is closed when the watermark
reaches its end. A late reading for an open window updates its original count
and sum. A reading for a closed one goes into the late-events table.

For example, a 00:01:55 reading arriving after 00:02:59 still counts.
After 00:03:00 the same reading would be too late. A different rack cannot
advance this clock. At the end of a finite replay the last windows remain
queryable and open until newer readings arrive.

[Window rule](stream/windows.py#L16-L21) · [Per-rack state](stream/windows.py#L46-L53) ·
[Expired rows](stream/sink.py#L48-L61)

## 4. What does delivery guarantee?

Kafka delivery is at least once. With stable unique IDs and the ledger retained,
a repeated event has one effect in PostgreSQL. This relies on one source profile
per database. The row lock serializes writers. That keeps the example simple
but limits parallel throughput.

For a larger deployment I would store each partition's next offset in the
same SQL transaction as its results and seek to that position on assignment.
I would also fence stale partition owners and replicate the broker and
database. One local broker cannot tolerate losing its disk. The replay file
allows this particular dataset to be recreated.

[Manual offsets](stream/consumer.py#L78-L82) · [Writer lock](stream/sink.py#L25) ·
[Primary keys](sql/001_schema.sql) · [Broker configuration](compose.yaml)
