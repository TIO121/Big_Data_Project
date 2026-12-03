#!/usr/bin/env python3
"""Hadoop Streaming mapper; input is plaintext or Base64 AES-GCM JSONL.

In this local teaching benchmark the AES key is passed as an environment
variable. Never use this insecure key-distribution method in production.
"""
import json
import os
import sys
from base64 import b64decode


def run_mapper(lines, key=None):
    # Delayed import allows streaming scripts to run outside repository imports.
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    import base64
    for line in lines:
        line = line.strip()
        if not line:
            continue
        if key is not None:
            payload = base64.b64decode(line, validate=True)
            line = AESGCM(key).decrypt(payload[:12], payload[12:], None).decode('utf-8')
        obj = json.loads(line)
        content = obj['text']
        yield f"{obj['category']}\t1\t{len(content)}\t{len(content.split())}"


def main():
    key = base64.b64decode(os.environ['BENCH_AES_KEY_B64']) if 'BENCH_AES_KEY_B64' in os.environ else None
    for record in run_mapper(sys.stdin, key):
        print(record)


if __name__ == '__main__':
    main()
