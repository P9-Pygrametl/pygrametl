# Contributions made to `pygrametl` during this project 

Our additions and reimplementations of `pygrametl`, with links to where each piece lives in
this repository.

## Overview

| Contribution | Type | Location |
|--------------|------|----------|
| `AsyncCSVSource` | Async extension of `CSVSource` | [asyncdatasources.py](pygrametl/asyncdatasources.py#L30) |
| `AsyncSQLSource` | Async extension of `SQLSource` | [asyncdatasources.py](pygrametl/asyncdatasources.py#L195) |
| `AsyncMergeJoiningSource` | Async extension of `MergeJoiningSource` | [asyncdatasources.py](pygrametl/asyncdatasources.py#L333) |
| `nogil.Value` & `JoinableQueue` | Thread-based helpers for free-threaded Python | [nogil.py](pygrametl/nogil.py#L7) |
| `PipelinedConnectionWrapper` | `ConnectionWrapper` using psycopg 3 pipeline mode | [__init__.py](pygrametl/__init__.py#L1298) |
| GIL-aware parallel backend | Process/thread selection in `parallel.py` | [parallel.py](pygrametl/parallel.py#L45) |
| Commit ordering fix | FIFO race fix in `SharedConnectionWrapperClient.commit()` | [parallel.py](pygrametl/parallel.py#L930) |

## asyncdatasources.py

New module with async versions of three existing data sources. It is re-exported
from `pygrametl.datasources`
[datasources.py](pygrametl/datasources.py#L859).

### AsyncCSVSource

An async extension of `CSVSource` (`CSVSource` is an alias for `csv.DictReader`).
It yields CSV rows as dictionaries and prefetches batches in a background
asyncio task.

- Implementation: [AsyncCSVSource](pygrametl/asyncdatasources.py#L30)
- Base source: [CSVSource](pygrametl/datasources.py#L76)

### AsyncSQLSource

An async extension of `SQLSource`. It iterates a query result as dictionaries
using an asynchronous connection and prefetches batches.

- Implementation: [AsyncSQLSource](pygrametl/asyncdatasources.py#L195)
- Base source: [SQLSource](pygrametl/datasources.py#L139)

### AsyncMergeJoiningSource

An async extension of `MergeJoiningSource`. It merge-joins two sorted
asynchronous data sources.

- Implementation: [AsyncMergeJoiningSource](pygrametl/asyncdatasources.py#L333)
- Base source: [MergeJoiningSource](pygrametl/datasources.py#L339)

## nogil.py

New helpers used by `parallel.py` when Python runs without the GIL (PEP 703).
They provide thread-based equivalents of `multiprocessing.Value` and
`multiprocessing.JoinableQueue`.

- Implementation: [nogil.py](pygrametl/nogil.py#L7)
- Used in: [parallel.py GIL check](pygrametl/parallel.py#L45)

## PipelinedConnectionWrapper

A new `ConnectionWrapper` subclass that uses psycopg 3 pipeline mode to batch
writes.

- Implementation: [PipelinedConnectionWrapper](pygrametl/__init__.py#L1298)
- Base class: [ConnectionWrapper](pygrametl/__init__.py#L651)

## parallel.py

`parallel.py` now selects process- or thread-based queues and workers depending
on whether the GIL is enabled, using `nogil.py` in the thread-based case:
[GIL check](pygrametl/parallel.py#L45).

It also removes a race condition in `SharedConnectionWrapperClient.commit()`
caused by `JoinableQueue` not guaranteeing FIFO order with multiple writers:
[commit](pygrametl/parallel.py#L930).
