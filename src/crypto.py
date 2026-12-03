"""Authenticated AES-GCM record encryption and optional RSA-OAEP key wrapping.

Demo keys are generated afresh per experiment. Never commit secrets or call
this student prototype a production key-management solution.
"""
import base64
import json
import os
import time
from pathlib import Path
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.asymmetric import rsa, padding
from cryptography.hazmat.primitives import hashes


def new_key():
    """AES-256-GCM uses a random 32-byte symmetric key."""
    return AESGCM.generate_key(bit_length=256)


def encrypt_line(line, key):
    """One independent 96-bit nonce and authentication tag per JSONL record."""
    nonce = os.urandom(12)
    ciphertext = AESGCM(key).encrypt(nonce, line.encode('utf-8'), None)
    return base64.b64encode(nonce + ciphertext).decode('ascii')


def decrypt_line(encoded, key):
    """Raise InvalidTag for tampered text or an incorrect key."""
    payload = base64.b64decode(encoded, validate=True)
    if len(payload) < 28:
        raise ValueError('Encrypted record too short')
    return AESGCM(key).decrypt(payload[:12], payload[12:], None).decode('utf-8')


def wrap_key(key):
    """RSA wraps only the small AES key—not the complete dataset."""
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    wrapped = private.public_key().encrypt(key, padding.OAEP(mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None))
    return private, wrapped


def unwrap_key(private, wrapped):
    return private.decrypt(wrapped, padding.OAEP(mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None))


def encrypt_file(src, dst, key):
    """Stream records; measure file encryption and disk writing together."""
    dst = Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    start = time.perf_counter()
    with open(src, encoding='utf-8') as fin, dst.open('w', encoding='ascii') as fout:
        for line in fin:
            fout.write(encrypt_line(line.rstrip('\n'), key) + '\n')
    return time.perf_counter() - start


def verify_file(plain_path, encrypted_path, key):
    """Compare every decrypted record to the original; fail on mismatch."""
    from itertools import zip_longest
    with open(plain_path, encoding='utf-8') as raw, open(encrypted_path, encoding='ascii') as enc:
        for index, (a, b) in enumerate(zip_longest(raw, enc), 1):
            if a is None or b is None or decrypt_line(b.strip(), key) != a.rstrip('\n'):
                raise AssertionError(f'Round-trip mismatch at record {index}')


def aggregate_lines(lines, key=None):
    """The exact same category/character/word aggregation for either engine."""
    from collections import defaultdict
    results = defaultdict(lambda: [0, 0, 0])
    for line in lines:
        if not line.strip():
            continue
        plaintext = decrypt_line(line.strip(), key) if key is not None else line
        obj = json.loads(plaintext)
        category = obj['category']
        text = obj['text']
        results[category][0] += 1
        results[category][1] += len(text)
        results[category][2] += len(text.split())
    return results
