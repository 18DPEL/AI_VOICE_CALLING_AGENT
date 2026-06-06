import asyncio
import json
import os

# Registry of locks per file path to prevent race conditions during concurrent tasks
_locks = {}

def get_file_lock(filepath: str) -> asyncio.Lock:
    if filepath not in _locks:
        _locks[filepath] = asyncio.Lock()
    return _locks[filepath]

async def safe_read_json(filepath: str, default_value: any = None) -> any:
    """Reads a JSON file concurrently-safe and asynchronously on a background thread."""
    lock = get_file_lock(filepath)
    async with lock:
        if not os.path.exists(filepath):
            return default_value
        
        def _read():
            try:
                with open(filepath, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception as e:
                print(f"[file_lock_util] Error reading {filepath}: {e}")
                return default_value
        return await asyncio.to_thread(_read)

async def safe_write_json(filepath: str, data: any):
    """Writes a JSON file concurrently-safe and asynchronously on a background thread."""
    lock = get_file_lock(filepath)
    async with lock:
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        def _write():
            try:
                with open(filepath, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=4, ensure_ascii=False)
            except Exception as e:
                print(f"[file_lock_util] Error writing {filepath}: {e}")
        await asyncio.to_thread(_write)
