# Streams

> This package is experimental. Its API can change.

Configure Stores with `stream_config=temporalio.streams.StreamConfig(stores=[...])`. Use
`create_stream` or `get_stream` on the client or in `temporalio.streams.workflow` to get a
`Stream`. The `temporalio.streams` package explains Stores, Producers, attempts, request ids,
fencing and offsets.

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
retries from separate Workflow Tasks. Core sets it to the started event ID of the
last completed Workflow Task, or zero for the first task. Each retry has its own
`attempt`.

## Read a Stream

A read needs a body type to decode the Records, so pass `body_type=` or a typed ref
such as `StreamRef[str](id=...)` to `get_stream`. A ref without a body type raises
`TypeError` when read. A Stream from `create_stream` without a body type accepts any
body.

## Intercept Stream calls

Stream calls go to a Store, not to the server, so a client `OutboundInterceptor` gets
them in their own hooks. These are `start_create_stream`, `start_append_records`,
`start_read_records` and `start_describe_stream`. Each one takes a typed
`StartNexusOperationInput` and returns a `NexusOperationHandle`. Stream calls don't
reach `start_nexus_operation` or the other generic Nexus hooks.

To retry a call, pass the same input or a `dataclasses.replace` copy of it to the next
interceptor again. Both keep the request id, so the Store can skip a write that it
already made when only its answer got lost.

## Workflow calls

- Appends are at-least-once. A Workflow Task retry can write its batch again, as a
  later attempt of the same Producer.
- A Store outage fails the Workflow Task, so the task runs again. Core fails the task
  for an append. A create or a describe raises a `RuntimeError`, and a call with no
  Store to go to raises a `ValueError`. Both fail the task unless Workflow code
  catches them or the Workflow's failure exception types include them.
- Core has no command for create and describe, so they run as Local Activities and
  pass through Worker interceptors.
- Await each call before the Workflow completes. Core can drop a call that's still
  pending when the Workflow completes.
