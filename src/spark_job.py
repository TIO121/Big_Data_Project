"""Spark RDD benchmark: one-pass text statistics from JSONL records.

Spark decrypts each record inside executors if the input is encrypted, then
counts documents, characters, and words per category. No ML training here.
"""
import time
import json
from src.crypto import decrypt_line


def summarize_partition(lines, key):
    """Compute local category totals to reduce shuffle overhead."""
    from collections import defaultdict
    totals = defaultdict(lambda: [0, 0, 0])
    for line in lines:
        if not line.strip():
            continue
        decoded = decrypt_line(line, key) if key else line
        record = json.loads(decoded)
        cat = record['category']
        content = record['text']
        totals[cat][0] += 1
        totals[cat][1] += len(content)
        totals[cat][2] += len(content.split())
    for category, triple in totals.items():
        yield (category, tuple(triple))


def run_spark(context, path, key=None, partitions=4):
    """Return wall time and deterministic totals; Spark session startup excluded."""
    start = time.perf_counter()
    rdd = context.textFile(str(path), minPartitions=partitions)
    # Serialized key is sent to local workers; do not use this for real PII.
    by_cat = rdd.mapPartitions(lambda iterator: summarize_partition(iterator, key))
    reduced = by_cat.reduceByKey(lambda a, b: (a[0]+b[0], a[1]+b[1], a[2]+b[2])).collect()
    elapsed = time.perf_counter() - start
    return elapsed, dict(sorted(reduced))
