"""Quick tests use artificial 2-record examples; no download or Spark needed."""
import base64
import json
from pathlib import Path
import pytest
from cryptography.exceptions import InvalidTag
from src.prepare_data import label_from_tags
from src.crypto import new_key, encrypt_line, decrypt_line, wrap_key, unwrap_key, encrypt_file, verify_file, aggregate_lines
from src.spark_job import summarize_partition
from hadoop.mapper import run_mapper
from hadoop.reducer import reduce_lines

SAMPLES=[json.dumps({'id':'a','category':'finance','text':'hello world'}),
         json.dumps({'id':'b','category':'finance','text':'good day'})]

def test_label():
    assert label_from_tags(['finance','legal'])=='finance'
    assert label_from_tags([])=='unknown'

def test_aes_roundtrip():
    key=new_key()
    assert decrypt_line(encrypt_line(SAMPLES[0],key),key)==SAMPLES[0]

def test_hybrid_key_roundtrip():
    key=new_key()
    priv,wrapped=wrap_key(key)
    assert unwrap_key(priv,wrapped)==key

def test_tamper_detection():
    key=new_key()
    encrypted=bytearray(base64.b64decode(encrypt_line(SAMPLES[0],key)))
    encrypted[-1]^=1
    with pytest.raises(InvalidTag):
        decrypt_line(base64.b64encode(encrypted).decode(),key)

def test_file_roundtrip(tmp_path):
    src=tmp_path/'p.jsonl'; dst=tmp_path/'enc'
    src.write_text('\n'.join(SAMPLES)+'\n')
    key=new_key()
    assert encrypt_file(src,dst,key)>=0
    verify_file(src,dst,key)

def test_spark_hadoop_equivalence():
    key=new_key()
    encrypted=[encrypt_line(line,key) for line in SAMPLES]
    expected={'finance':(2,19,4)}
    assert dict(summarize_partition(iter(SAMPLES),None))==expected
    assert dict(summarize_partition(iter(encrypted),key))==expected
    assert {k:tuple(v) for k,v in aggregate_lines(SAMPLES).items()}==expected
    mapper=list(run_mapper(encrypted,key))
    reducer=list(reduce_lines(sorted(mapper)))
    assert reducer==['finance\t2\t19\t4']

def test_hadoop_plaintext_mapper():
    """Hadoop mapper must produce the same result without encryption."""
    mapped = list(run_mapper(SAMPLES))
    assert list(reduce_lines(sorted(mapped))) == ['finance\t2\t19\t4']


def test_reducer_multiple_categories():
    """Categories are reduced independently after the shuffle sorts keys."""
    lines = ['finance\t1\t3\t1', 'finance\t1\t5\t2', 'medical\t1\t7\t3']
    assert list(reduce_lines(lines)) == ['finance\t2\t8\t3','medical\t1\t7\t3']


def test_reject_truncated_ciphertext():
    with pytest.raises(ValueError):
        decrypt_line(base64.b64encode(b'a'*10).decode(), new_key())
