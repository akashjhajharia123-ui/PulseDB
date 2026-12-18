import hashlib


def partition_for(key: str, count: int) -> int:
    """Stable key -> partition mapping (same key, same partition, same order)."""
    if count < 1:
        raise ValueError("count must be positive")
    digest = hashlib.blake2b(key.encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big") % count
