"""Read an optional checksummed, chunked checkpoint from private configuration.

Only generic variable names live in source control. Values stay in the host's
private configuration; never log or expose them.
"""
import base64
import binascii
import hashlib
import os

MAX_PARTS = 128
MAX_PART_SIZE = 8192


def read_checkpoint(prefix, env=None):
    env = os.environ if env is None else env
    relevant = any(k.startswith(prefix + "_") for k in env)
    if not relevant:
        return None
    count_key = prefix + "_PARTS"
    digest_key = prefix + "_SHA256"
    try:
        count = int(env[count_key])
        digest = env[digest_key]
    except (ValueError, KeyError) as exc:
        raise ValueError("Incomplete checkpoint configuration") from exc
    if not 1 <= count <= MAX_PARTS or len(digest) != 64:
        raise ValueError("Invalid checkpoint metadata")
    parts = []
    for i in range(1, count + 1):
        part = env.get(f"{prefix}_{i:03d}")
        if not part or len(part) > MAX_PART_SIZE:
            raise ValueError("Missing or invalid checkpoint part")
        parts.append(part)
    try:
        payload = base64.b64decode("".join(parts), validate=True)
    except (ValueError, binascii.Error) as exc:
        raise ValueError("Invalid encoded checkpoint") from exc
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError("Checkpoint checksum mismatch")
    return payload
