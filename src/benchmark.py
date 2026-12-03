"""Run Spark encryption benchmarks and optionally Hadoop Streaming jobs.

Usage: python -m src.benchmark --sizes 10000 100000 0 --repeats 3
Reads prepared files from src.prepare_data; never silently invents results.
"""
import argparse
import base64
import csv
import json
import os
import subprocess
import time
from pathlib import Path
from src.crypto import new_key, encrypt_file, verify_file, wrap_key, unwrap_key
from src.spark_job import run_spark

FIELDS = ['framework', 'mode', 'rows', 'trial', 'input_bytes', 'stored_bytes',
          'encryption_s', 'key_wrap_s', 'processing_s', 'total_s', 'throughput_mb_s', 'categories', 'validated']


def run_hadoop(src, key, output_base, streaming_jar):
    """Use real Hadoop Streaming, not a Python approximation of MapReduce."""
    output = output_base.resolve()
    # Hadoop refuses output paths that exist before a job starts.
    if output.exists():
        raise FileExistsError(output)
    env = os.environ.copy()
    if key:
        env['BENCH_AES_KEY_B64'] = base64.b64encode(key).decode('ascii')
    # Hadoop local mode avoids needing HDFS; still requires Hadoop installed.
    cmd = ['hadoop', 'jar', str(streaming_jar), '-D', 'mapreduce.framework.name=local',
           '-D', 'fs.defaultFS=file:///', '-D', 'mapreduce.job.reduces=1',
           '-files', 'hadoop/mapper.py,hadoop/reducer.py',
           '-input', str(Path(src).resolve()), '-output', str(output),
           '-mapper', 'python3 mapper.py', '-reducer', 'python3 reducer.py']
    if key:
        cmd[11:11] = ['-cmdenv', 'BENCH_AES_KEY_B64=' + env['BENCH_AES_KEY_B64']]
    started = time.perf_counter()
    subprocess.run(cmd, check=True, env=env)
    elapsed = time.perf_counter()-started
    totals = {}
    for part in output.glob('part-*'):
        for line in part.read_text().splitlines():
            cat, a, b, c = line.split('\t')
            totals[cat] = (int(a), int(b), int(c))
    return elapsed, totals


def append_record(path, item):
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with path.open('a', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, FIELDS)
        if new:
            writer.writeheader()
        writer.writerow(item)


def benchmark(sizes, repeats, threads, framework, jar, root):
    """Reuse one SparkContext; compare identical inputs and verify equal totals."""
    ctx = None
    if framework in ('spark', 'both'):
        from pyspark import SparkConf, SparkContext
        conf = SparkConf().setMaster(f'local[{threads}]').setAppName('PrivasisEncryptionBenchmark')
        ctx = SparkContext.getOrCreate(conf)
        ctx.setLogLevel('ERROR')
    results = root / 'results' / 'benchmark.csv'
    try:
        for size in sizes:
            # The full corpus name is discovered from the preparation manifest.
            manifest = json.loads((root / 'data/prepared/manifest.json').read_text())
            requested = manifest['source_rows'] if size == 0 else size
            plain = root / f'data/prepared/privasis_{requested}.jsonl'
            if not plain.exists():
                raise FileNotFoundError(f'{plain}. Run python -m src.prepare_data first.')
            plain_bytes = plain.stat().st_size
            for trial in range(1, repeats+1):
                # The same file and record order are used in every condition.
                reference = None
                for mode in ('plaintext', 'aes_gcm', 'hybrid'):
                    key = None
                    encrypt_seconds = wrap_seconds = 0.0
                    target = plain
                    if mode != 'plaintext':
                        key = new_key()
                        if mode == 'hybrid':
                            t0 = time.perf_counter()
                            private, wrapped = wrap_key(key)
                            key = unwrap_key(private, wrapped)
                            wrap_seconds = time.perf_counter()-t0
                        target = root / f'data/encrypted/privasis_{requested}_{trial}_{mode}.enc'
                        encrypt_seconds = encrypt_file(plain, target, key)
                        # Outside timing, validate every decrypted line for correctness.
                        verify_file(plain, target, key)
                    for engine in (['spark','hadoop'] if framework=='both' else [framework]):
                        if engine == 'spark':
                            process_seconds, summary = run_spark(ctx, target, key, threads)
                        else:
                            if not jar:
                                raise ValueError('--streaming-jar is required for Hadoop')
                            out = root / f'results/hadoop_{requested}_{trial}_{mode}'
                            process_seconds, summary = run_hadoop(target, key, out, jar)
                        if reference is None:
                            reference = summary
                        if summary != reference:
                            raise AssertionError(f'Incorrect totals: {engine}/{mode} vs baseline')
                        total = encrypt_seconds + wrap_seconds + process_seconds
                        row = {'framework':engine, 'mode':mode, 'rows':requested, 'trial':trial,
                               'input_bytes':plain_bytes, 'stored_bytes':target.stat().st_size,
                               'encryption_s':round(encrypt_seconds, 4), 'key_wrap_s':round(wrap_seconds, 4),
                               'processing_s':round(process_seconds, 4), 'total_s':round(total, 4),
                               'throughput_mb_s':round(plain_bytes / 1e6 / total, 4),
                               'categories':len(summary), 'validated':True}
                        append_record(results, row)
                        print(f'{engine:6} {mode:9} rows={requested} trial={trial} total={total:.2f}s', flush=True)
    finally:
        if ctx is not None:
            ctx.stop()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--sizes', type=int, nargs='+', default=[10000,100000,500000,0], help='0 means full corpus')
    p.add_argument('--repeats', type=int, default=3)
    p.add_argument('--threads', type=int, default=4)
    p.add_argument('--framework', choices=['spark','hadoop','both'], default='spark')
    p.add_argument('--streaming-jar', default=None, help='Path to hadoop-streaming-*.jar')
    a=p.parse_args()
    if a.repeats < 1 or a.threads < 1:
        p.error('--repeats and --threads must be positive')
    benchmark(a.sizes, a.repeats, a.threads, a.framework, a.streaming_jar, Path('.').resolve())

if __name__ == '__main__':
    main()
