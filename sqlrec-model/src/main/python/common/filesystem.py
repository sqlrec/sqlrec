"""Protocol-agnostic filesystem utilities shared across SqlRec Python modules.

Supports any storage protocol that fsspec can handle (hdfs, s3, gs, jfs, etc.),
plus local paths. All protocols rely on fsspec's native configuration (env vars,
config files, etc.).

Provides three layers of API:

**Layer A — Path resolution** (``url_to_fs``):
    Split a path into ``(fsspec filesystem, full_path)``. Filesystem instances
    are resolved through fsspec, which manages filesystem instance caching.

**Layer B — Explicit helpers** (``read_text``, ``write_binary``, …):
    High-level functions for common I/O operations. Use these when you need
    precise control or when third-party libraries perform C-level I/O that
    monkeypatching cannot intercept (e.g. CatBoost ``load_model``).

**Layer C — Monkeypatch** (``apply_monkeypatch`` / ``remove_monkeypatch``):
    Patch ``builtins.open``, ``os.makedirs``, ``os.path.exists`` etc. so that
    standard library calls transparently work with any fsspec-supported
    protocol. Opt-in — call ``apply_monkeypatch()`` at process startup if needed.
"""
from __future__ import annotations

import builtins
import glob as glob_module
import json
import os
import shutil
import tempfile
from contextlib import contextmanager
from typing import Any, Iterable, Iterator

import fsspec
import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Original function references (saved at import time for monkeypatch restore).
# ---------------------------------------------------------------------------
_original_open = builtins.open
_original_makedirs = os.makedirs
_original_listdir = os.listdir
_original_remove = os.remove
_original_isdir = os.path.isdir
_original_exists = os.path.exists
_original_copy = shutil.copy
_original_glob = glob_module.glob
_original_getsize = os.path.getsize

# ===========================================================================
# Layer A — Path resolution
# ===========================================================================

def url_to_fs(path: str) -> tuple[fsspec.AbstractFileSystem | None, str]:
    """Convert a path to ``(filesystem, full_path)``.

    For local paths (no protocol prefix), returns ``(None, path)`` so callers
    fall back to standard ``open()`` / ``os`` calls. For remote paths (any
    fsspec-supported protocol), fsspec resolves the filesystem for that URL.
    """
    protocol, _ = fsspec.core.split_protocol(path)
    if protocol is None:
        return None, path
    fs, _ = fsspec.core.url_to_fs(path)
    return fs, path


# ===========================================================================
# Layer B — Explicit helper functions
# ===========================================================================

def read_text(path: str) -> str:
    """Read a text file (UTF-8) from local or remote storage."""
    with _patched_open(path, "r", encoding="utf-8") as f:
        return f.read()


def write_text(path: str, content: str) -> None:
    """Write text, creating parent dirs as needed."""
    _ensure_parent_directory(path)
    with _patched_open(path, "w", encoding="utf-8") as f:
        f.write(content)


def read_binary(path: str) -> bytes:
    """Read a binary file from local or remote storage."""
    with _patched_open(path, "rb") as f:
        return f.read()


def write_binary(path: str, data: bytes) -> None:
    """Write binary data, creating parent dirs as needed."""
    _ensure_parent_directory(path)
    with _patched_open(path, "wb") as f:
        f.write(data)


def _ensure_parent_directory(path: str) -> None:
    parent = path.rpartition("/")[0]
    if parent:
        _patched_makedirs(parent, exist_ok=True)


def load_pipeline_config(path: str) -> dict[str, Any]:
    """Load the JSON pipeline.config produced by the Java side."""
    return json.loads(read_text(path))


def read_parquet_table(paths: str | Iterable[str], *, columns: list[str] | None = None) -> pa.Table:
    """Read parquet files into a single Table, optionally selecting ordered columns per file."""
    if isinstance(paths, str):
        path_list = [p.strip() for p in paths.split(",") if p.strip()]
    else:
        path_list = [p.strip() for p in paths if p.strip()]
    if not path_list:
        raise ValueError("No training data paths provided")

    tables: list[pa.Table] = []
    for p in path_list:
        if any(c in p for c in "*?["):
            # Glob pattern (e.g. "dir/*.parquet"): expand and filter.
            file_paths = [fp for fp in _patched_glob(p, recursive=True)
                          if fp.endswith(".parquet")]
        elif _patched_isdir(p):
            # Directory: glob all .parquet files recursively.
            file_paths = _patched_glob(p.rstrip("/") + "/**/*.parquet", recursive=True)
        else:
            file_paths = [p]
        if not file_paths:
            raise FileNotFoundError(f"No parquet files found at {p}")
        for fp in file_paths:
            fs, _ = url_to_fs(fp)
            with pq.ParquetFile(fp, filesystem=fs) as pf:
                if columns is None:
                    tables.append(pf.read())
                    continue
                available = set(pf.schema_arrow.names)
                missing = [name for name in columns if name not in available]
                if missing:
                    raise ValueError(f"Parquet file '{fp}' is missing required columns: {missing}")
                # Parquet projections can also match nested paths. Select exact top-level names.
                table = pf.read(columns=columns).select(columns)

            if tables and table.schema != tables[0].schema:
                for expected, actual in zip(tables[0].schema, table.schema):
                    if actual != expected:
                        raise ValueError(
                            f"Parquet file '{fp}' has incompatible column '{actual.name}': "
                            f"expected {expected}, found {actual}"
                        )
            tables.append(table)
    return pa.concat_tables(tables)


def to_pandas(table: pa.Table):
    """Convert an Arrow Table to a pandas DataFrame.

    Uses ``self_destruct=True`` to release Arrow buffers as each column is
    converted, reducing peak memory from ~2x to ~1x the data size.

    ``use_threads=False`` avoids a temporary double-buffering spike that
    occurs when multi-threaded conversion allocates all output columns
    before releasing any Arrow input buffers.
    """
    return table.to_pandas(self_destruct=True, use_threads=False)


def download_dir(remote_dir: str, local_dir: str) -> None:
    """Download all files from ``remote_dir`` into ``local_dir`` recursively.

    Used by the container entrypoint to cache model artifacts locally before
    launching the C++ inference server.
    """
    fs, full = url_to_fs(remote_dir)
    _original_makedirs(local_dir, exist_ok=True)
    if fs is not None:
        base_path = fs._strip_protocol(full)
        for entry in fs.find(base_path):
            if not fs.isfile(entry):
                continue
            rel = os.path.relpath(fs._strip_protocol(entry), base_path)
            if rel == ".." or rel.startswith("../"):
                raise ValueError(f"File outside model directory: {entry}")
            local_path = os.path.join(local_dir, rel)
            local_parent = os.path.dirname(local_path)
            if local_parent:
                _original_makedirs(local_parent, exist_ok=True)
            with fs.open(entry, "rb") as src, _original_open(local_path, "wb") as dst:
                shutil.copyfileobj(src, dst)
    else:
        shutil.copytree(full, local_dir, dirs_exist_ok=True)


@contextmanager
def temporary_file(suffix: str) -> Iterator[str]:
    """Yield a local file path, removing the file when the operation finishes."""
    fd, path = tempfile.mkstemp(suffix=suffix)
    os.close(fd)
    try:
        yield path
    finally:
        os.remove(path)


def copy_file(src_path: str, dst_path: str) -> None:
    """Copy a file from src to dst, streaming in chunks.
    Both paths can be local or remote (hdfs://, jfs://, s3://, etc.).
    """
    src_fs, src_full = url_to_fs(src_path)
    dst_fs, dst_full = url_to_fs(dst_path)

    # Ensure parent directory exists for destination.
    if dst_fs is not None:
        parent = dst_full.rsplit("/", 1)[0] if "/" in dst_full else ""
        if parent:
            dst_fs.makedirs(parent, exist_ok=True)
    else:
        parent = os.path.dirname(dst_full)
        if parent:
            _original_makedirs(parent, exist_ok=True)

    # Stream copy.
    open_src = src_fs.open if src_fs is not None else _original_open
    open_dst = dst_fs.open if dst_fs is not None else _original_open
    with open_src(src_full, "rb") as src, open_dst(dst_full, "wb") as dst:
        shutil.copyfileobj(src, dst)


# ===========================================================================
# Layer C — Monkeypatch (opt-in)
# ===========================================================================

def _patched_open(path, mode="r", *args, **kwargs):
    fs, full = url_to_fs(path)
    if fs is not None:
        return fs.open(full, mode, *args, **kwargs)
    return _original_open(full, mode, *args, **kwargs)


def _patched_makedirs(path, mode=0o777, exist_ok=False):
    fs, full = url_to_fs(path)
    if fs is not None:
        return fs.makedirs(full, exist_ok=exist_ok)
    return _original_makedirs(full, mode=mode, exist_ok=exist_ok)


def _patched_isdir(path):
    fs, full = url_to_fs(path)
    if fs is not None:
        return fs.isdir(full)
    return _original_isdir(full)


def _patched_listdir(path):
    fs, full = url_to_fs(path)
    if fs is not None:
        return fs.ls(full, detail=False)
    return _original_listdir(full)


def _patched_remove(path):
    fs, full = url_to_fs(path)
    if fs is not None:
        return fs.rm(full)
    return _original_remove(full)


def _patched_exists(path):
    fs, full = url_to_fs(path)
    if fs is not None:
        return fs.exists(full)
    return _original_exists(full)


def _patched_copy(src, dst, *args, **kwargs):
    src_fs, src_full = url_to_fs(src)
    dst_fs, dst_full = url_to_fs(dst)
    if src_fs is not None or dst_fs is not None:
        src_fs = src_fs or fsspec.filesystem("file")
        dst_fs = dst_fs or fsspec.filesystem("file")
        with src_fs.open(src_full, "rb") as fsrc:
            with dst_fs.open(dst_full, "wb") as fdst:
                shutil.copyfileobj(fsrc, fdst)
        return dst
    return _original_copy(src, dst, *args, **kwargs)


def _patched_glob(pattern, *args, **kwargs):
    fs, full = url_to_fs(pattern)
    if fs is not None:
        native_pattern = fs._strip_protocol(full)
        suffix = native_pattern.strip("/")
        prefix = full.rstrip("/")[:-len(suffix)] if suffix else full
        # Arrow's HDFS glob returns no matches for a trailing slash. Preserve
        # Python's directory-only semantics, used by TZRec checkpoint discovery.
        directories_only = full.endswith("/")
        if directories_only:
            native_pattern = native_pattern.rstrip("/")
        return [path if "://" in path else prefix + path.lstrip("/")
                for path in fs.glob(native_pattern, *args, **kwargs)
                if not directories_only or fs.isdir(path)]
    return _original_glob(pattern, *args, **kwargs)


def _patch_get_size(filename):
    fs, full = url_to_fs(filename)
    if fs is not None:
        return fs.size(full)
    return _original_getsize(full)


def apply_monkeypatch():
    """Patch ``builtins.open``, ``os.makedirs``, etc. to support remote paths.

    After calling this, standard library calls transparently work with any
    fsspec-supported protocol (hdfs, s3, gs, jfs, etc.). Call
    :func:`remove_monkeypatch` to restore originals.
    """
    builtins.open = _patched_open
    os.makedirs = _patched_makedirs
    os.path.isdir = _patched_isdir
    os.listdir = _patched_listdir
    os.remove = _patched_remove
    os.path.exists = _patched_exists
    shutil.copy = _patched_copy
    glob_module.glob = _patched_glob
    os.path.getsize = _patch_get_size


def remove_monkeypatch():
    """Restore original builtins/os/shutil functions."""
    builtins.open = _original_open
    os.makedirs = _original_makedirs
    os.path.isdir = _original_isdir
    os.listdir = _original_listdir
    os.remove = _original_remove
    os.path.exists = _original_exists
    shutil.copy = _original_copy
    glob_module.glob = _original_glob
    os.path.getsize = _original_getsize
