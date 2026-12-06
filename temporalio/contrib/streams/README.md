# Stream helpers

> This package is experimental. Its API can change.

`temporalio.contrib.streams` has helpers for the SDK's Stream API. Configure Stores with
`stream_config=temporalio.streams.StreamConfig(stores=[...])`. Use `create_stream` or `get_stream`
on the client or `temporalio.workflow` to get a `Stream`. The `temporalio.streams` module explains
Stores, Producers, attempts, request ids, fencing and offsets.

`temporalio.contrib.workflow_streams` is a separate API that stores events in
Workflow state.

## `BufferedAppender`

Each append is one Store call. `BufferedAppender` turns the frequent appends of client or Activity
code into fewer, larger calls.

```python
from temporalio.contrib.streams import BufferedAppender

async with BufferedAppender(stream) as tokens:
    async for token in model_tokens():
        tokens.append(token)
```

`append` returns immediately. When no write is running, the appender starts one on
the next turn of the event loop with the buffered Records. Records that arrive
during a write form the next batch. Writes run one at a time, so Records keep their
order.

`async with` flushes before exit. Without it, call `await tokens.flush()` before
the Activity ends. Otherwise the last write can run after the Activity ends, even
after a write of a later attempt, and nobody gets its error.

The buffer has no size limit. Await `flush()` from time to time if the code appends
faster than the Store writes. Set the appender's `max_batch_records` to stay within the
client's batch count limit. The client's byte limits still apply.

A failed batch stops later writes, so readers never see a gap. Later `append` and
`flush` calls raise that error, or `RuntimeError` if the write was cancelled.
`unwritten` counts the Records in the failed batch and the buffer behind it. The
Store may still have the failed batch, if only its answer got lost.

Workflow code doesn't use the appender. It passes all its values to one `append` call.

## Store a Producer

`current_producer()` returns the running Activity attempt's Producer. Use
`as_producer` to restore it from heartbeat details. Pass the restored value as
`append(..., producer=...)` when resumed work must keep that Producer.

A `WorkflowProducer` includes `workflow_task_id` so readers can distinguish
retries from separate Workflow Tasks. The SDK sets it to the started event ID of the
last completed Workflow Task, or zero for the first task. Each retry has its own
`attempt`.

## Read a Stream

A read needs a body type to decode the Records, so pass `body_type=` or a typed ref
such as `StreamRef[str](id=...)` to `get_stream`. A ref without a body type raises
`TypeError` when read. A Stream from `create_stream` without a body type accepts any
body.

A Stream has no close, so a reader can't tell that no more Records will come. Stop
at a last Record that the application defines, or cancel the iterator. `read` and
`read_pages` go on after empty pages, and `read_pages` yields them. `read_page`
returns one page and has no default wait.

With no `wait`, an iterator asks for its first page immediately, then waits up to
one minute for each later page, so a reader at the end of a Stream doesn't poll in a
busy loop. An explicit `wait` applies to every page. A wait of zero doesn't wait, so
an idle Stream gives one empty page after another. A client iterator yields to the
event loop only when its Store call does. So with a wait of zero, a Store that answers
without awaiting anything, such as `MemoryStreamStore`, can keep the loop busy on an
idle Stream.

A positive `rpc_timeout` caps the wait of client and Activity reads below that
timeout, so the Store can answer before the timeout fails the read. An Activity that
heartbeats between Records needs a `wait` shorter than its heartbeat timeout, or a
separate heartbeat task.

## Workflow calls

- Appends are at-least-once. A Workflow Task retry can write its batch again, as a
  later attempt of the same Producer.
- A Store outage or a missing Store fails the Workflow Task, even if Workflow code
  catches the error, so History never records a call that no Store served.
- Core has no command for create and describe, so they run as Local Activities and
  pass through Worker interceptors.
- Await each call before the Workflow completes. Core can drop a call that's still
  pending when the Workflow completes.

## Workflow reads

A read that waits keeps its Workflow Task open, so it can delay Signal handling until
it returns or the Worker's `stream_read_time` runs out. At that limit, `read_page`
returns an empty page. Iterators go on across Workflow Tasks. Each page adds a result
to History, so short waits on an idle Stream can make History grow fast.

A live page has at most 256 Records and 4 MiB by default. The reads of one Workflow
Task get at most 16 MiB in all. A live read fails if a Record is larger than
`StreamConfig.max_record_bytes`. A replay keeps the pages that the first run got, even
if the Worker's limits are lower at replay.

History keeps a digest of each page, not its Records. So a replay reads the same
Records from the Store again and checks them against the digest. Keep Records for the
Workflow's life and for any later replay, query or reset. Values in Workflow state
don't remove this need, because the replay reads the Store all the same.

A body that doesn't match the declared type fails the Workflow Task.
