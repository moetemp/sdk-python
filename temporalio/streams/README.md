# Streams

> This package is experimental. Its API can change.

Configure Stores with `stream_config=temporalio.streams.StreamConfig(stores=[...])`. Use
`create_stream` or `get_stream` on the client or in `temporalio.streams.workflow` to get a
`Stream`. The `temporalio.streams` package explains Stores, Producers, attempts, request ids,
fencing and offsets.

## `BufferedAppender`

Each append is one Store call. `BufferedAppender` batches the frequent appends of client or
Activity code.

```python
from temporalio.streams import BufferedAppender

async with BufferedAppender(stream) as tokens:
    async for token in model_tokens():
        tokens.append(token)
```

`append` returns immediately. On the next turn of the event loop, a writer task writes
the buffered Records, and it keeps writing batches until the buffer is empty. Records
that arrive during a write form the next batch. Writes run one at a time, so Records
keep their order. So the appender makes fewer, larger calls only when the code appends
faster than the Store writes.

`async with` flushes before exit. Without it, call `await tokens.flush()` before
the Activity ends. Otherwise the last write can run after the Activity ends, even
after a write of a later attempt, and nobody gets its error.

The buffer has no size limit. Await `flush()` from time to time if the code appends
faster than the Store writes. Set the appender's `max_batch_records` to stay within the
client's batch count limit. The client's byte limits still apply.

Set `min_batch_records` to make the writer wait until that many Records are buffered, so
slow appends share calls too. Records under the minimum wait for more appends or a flush,
and readers see them only after that write. So always flush at the end. `async with` does
that.

A failed batch stops later writes, so readers never see a gap. Later `append` and
`flush` calls raise that error, or `RuntimeError` if the write was cancelled.
`unwritten` counts the Records in the failed batch and the buffer behind it. The
Store may still have the failed batch, if only its answer got lost.

Workflow code doesn't use the appender. It passes all its values to one `append` call.

## Keep a Producer across attempts

`current_producer()` returns the running Activity attempt's Producer. To keep it in a
later attempt, store it and pass it back as `append(..., producer=...)`. Heartbeat
details come back without a type hint, so heartbeat the Producer as a payload and
convert it back with the `Producer` type:

```python
from temporalio import activity
from temporalio.nexus.system.stream_service import Producer
from temporalio.streams import current_producer

activity.heartbeat(activity.payload_converter().to_payload(current_producer()))

# In a later attempt:
details = activity.info().heartbeat_details
if details:
    producer = activity.payload_converter().from_payload(details[0], Producer)
```

A `WorkflowProducer` includes `workflow_task_id` so readers can distinguish
retries from separate Workflow Tasks. The SDK sets it to the started event ID of the
last completed Workflow Task, or zero for the first task. Each retry has its own
`attempt`.

## Read a Stream

A read needs a body type to decode the Records, so pass `body_type=` or a typed ref
such as `StreamRef[str](id=...)` to `get_stream`. A ref without a body type raises
`TypeError` when read. A Stream from `create_stream` without a body type accepts any
body.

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
