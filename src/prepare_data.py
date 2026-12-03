"""Download NVIDIA Privasis-USA corpus and prepare deterministic JSONL subsets.

We use the official Parquet columns: id, record_tags, record. This script does
NOT create fictitious financial transactions or alter the original dataset.
"""
import argparse
import json
from pathlib import Path


def label_from_tags(tags):
    """Choose the first tag, matching the report's single-label convention."""
    if tags is None or len(tags) == 0:
        return 'unknown'
    return str(tags[0])


def prepare(parquet_path, sizes, output_dir):
    """Stream row batches so the full ~6GB Parquet file needn't fit in RAM."""
    import pyarrow.parquet as pq
    source = pq.ParquetFile(str(parquet_path))
    expected = {'id', 'record_tags', 'record'}
    if not expected.issubset(source.schema_arrow.names):
        raise ValueError(f'Expected columns {expected}; found {source.schema_arrow.names}')
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    sizes = sorted(set(sizes))
    if any(n < 0 for n in sizes):
        raise ValueError('Sizes must be >=0; use 0 to request full corpus')
    max_rows = source.metadata.num_rows if 0 in sizes else max(sizes)
    if max_rows > source.metadata.num_rows:
        raise ValueError(f'Requested {max_rows} records but file has {source.metadata.num_rows}')
    targets = [(n if n else source.metadata.num_rows) for n in sizes]
    handles = {n: (output_dir / f'privasis_{n}.jsonl').open('w', encoding='utf-8') for n in targets}
    seen = 0
    try:
        for batch in source.iter_batches(batch_size=4096, columns=['id','record_tags','record']):
            for obj in batch.to_pylist():
                if seen >= max_rows:
                    break
                # JSONL is shared by both engines. Store only required fields.
                item = {'id': obj['id'], 'category': label_from_tags(obj['record_tags']), 'text': obj['record'] or ''}
                line = json.dumps(item, ensure_ascii=False, separators=(',', ':')) + '\n'
                for n, handle in handles.items():
                    if seen < n:
                        handle.write(line)
                seen += 1
            if seen >= max_rows:
                break
    finally:
        for handle in handles.values():
            handle.close()
    manifest = {'source': str(parquet_path), 'source_rows': source.metadata.num_rows,
                'prepared_rows': seen, 'files': {str(n): str(output_dir / f'privasis_{n}.jsonl') for n in targets}}
    (output_dir / 'manifest.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    return manifest


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--parquet', default='data/raw/corpus.parquet')
    p.add_argument('--sizes', nargs='+', type=int, default=[10000, 100000, 500000, 0], help='0 means all records')
    p.add_argument('--out', default='data/prepared')
    a = p.parse_args()
    source = Path(a.parquet)
    if not source.exists():
        from huggingface_hub import hf_hub_download
        print('Downloading official NVIDIA corpus.parquet (multi-GB download)...', flush=True)
        remote = hf_hub_download(repo_id='nvidia/Privasis-USA', repo_type='dataset', filename='corpus.parquet', local_dir='data/raw')
        source = Path(remote)
    print(json.dumps(prepare(source, a.sizes, a.out), indent=2))


if __name__ == '__main__':
    main()
