"""Stream calls of Workflow code.

Workflow code must do the same thing each time it replays, but a Store call is I/O
whose answer can change. So Workflow code never calls a Store itself:

* An append is a command. Core makes the Store call while the Workflow Task is
  open, gives Workflow code the result in an activation, and records the result in
  a ``core_stream_append`` marker in History. A replay takes the result from the
  marker and doesn't call the Store, so it writes nothing.
* Core has no command for create and describe, so they run as Local Activities of
  the SDK. History records their results as it does for any Local Activity.

Each append command names its Store: the one that the call's ref names, or else
the one that the selector picks, or the only Store. So Core fails a replay that ends
up with another Store. A create or describe passes the Store name to its Local
Activity, and a create returns a ref with that name, so later calls on the Stream
keep that Store.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Callable, Generator
from typing import TYPE_CHECKING, Any, TypeVar, cast

import google.protobuf.json_format
import google.protobuf.message
from nexusrpc import OutputT

import temporalio.activity
import temporalio.api.failure.v1
import temporalio.api.sdk.v1 as sdk
import temporalio.api.stream.v1
import temporalio.api.streamservice.v1 as proto
import temporalio.bridge.proto.workflow_activation
import temporalio.bridge.streams
import temporalio.common
import temporalio.exceptions
import temporalio.streams
import temporalio.workflow
from temporalio.api.enums.v1 import StreamErrorReason
from temporalio.bridge.proto.workflow_activation import StreamAppended
from temporalio.client._stream_store import (
    _call_operation,
    _check_stream_id,
    _create_request,
    _model_from_proto,
    _model_to_proto,
    _StoreCaller,
)
from temporalio.nexus.system.stream_service import models
from temporalio.streams import StreamError

from ._interceptor import StartLocalActivityInput, StartNexusOperationInput

if TYPE_CHECKING:
    from ._workflow_instance import _WorkflowInstanceImpl

_STORE_CALL_ACTIVITY = "__temporal_stream_store_call"

_T = TypeVar("_T")


class _WorkflowStreams:  # pyright: ignore[reportUnusedClass]
    """The Stream calls of one Workflow run. Appends become Core commands, and
    create and describe become Local Activities, because Core has no commands for
    them.
    """

    def __init__(self, instance: _WorkflowInstanceImpl) -> None:
        self._instance = instance
        self._appends: dict[int, asyncio.Future[StreamAppended]] = {}
        self.task_error: Exception | None = None

    async def start(
        self, input: StartNexusOperationInput[Any, OutputT]
    ) -> temporalio.workflow.NexusOperationHandle[OutputT]:
        """Make a Stream call, and return its handle when the call is done.

        Each call adds its command before its first wait, so that the commands keep
        the order of the calls.
        """
        instance = self._instance
        instance._assert_not_read_only("start a Stream call")
        request = input.input
        response: google.protobuf.message.Message
        if isinstance(request, models.AppendRecordsRequest):
            response = await self._append(request)
        elif isinstance(request, models.CreateStreamRequest):
            response = await self._create(request)
        elif isinstance(request, models.DescribeStreamRequest):
            response = await self._describe(request)
        else:
            raise TypeError(
                f"{type(request).__name__} is not a Stream request of Workflow code"
            )
        output_type: Any = input.output_type
        return _StreamCall(
            _model_from_proto(
                response,
                output_type,
                instance._context_free_payload_converter,
                instance._context_free_failure_converter,
            )
        )

    async def _append(
        self, request: models.AppendRecordsRequest[Any]
    ) -> proto.AppendRecordsResponse:
        instance = self._instance
        store = self._store(request.stream_ref)
        # The generated converter encodes each Record body with the Workflow's payload
        # converter. Core adds the Producer, so the command has no Producer.
        message = _model_to_proto(
            request,
            instance._context_free_payload_converter,
            instance._context_free_failure_converter,
        )
        assert isinstance(message, sdk.AppendRecordsRequest)
        seq = instance._next_seq("stream_append")
        append = instance._add_command().append_to_stream
        append.seq = seq
        # Core checks the Store of a command on replay.
        append.stream.id, append.stream.store = request.stream_ref.id, store.name()
        append.bodies.extend(record.body for record in message.records)
        result = self._appends[seq] = instance.create_future()
        appended = await _wait(result)
        return proto.AppendRecordsResponse(
            first_offset=appended.first_offset, last_offset=appended.last_offset
        )

    async def _create(
        self, request: models.CreateStreamRequest[Any]
    ) -> sdk.CreateStreamResponse:
        store = self._store(request.new_stream_ref)
        # Each run of a chain has the same first execution run id. A later run that
        # creates the Stream again sends the first request id, and the Store takes it
        # as a resend.
        answer = await self._call_store(
            store,
            "CreateStream",
            _create_request(request),
            self._instance._info.first_execution_run_id,
        )
        # The result has the ref with the Store name, so a replay gets the Store of
        # the first run.
        return sdk.CreateStreamResponse.FromString(answer)

    async def _describe(
        self, request: models.DescribeStreamRequest[Any]
    ) -> proto.DescribeStreamResponse:
        store = self._store(request.stream_ref)
        describe = proto.DescribeStreamRequest(stream_id=request.stream_ref.id)
        _check_stream_id(describe.stream_id)
        answer = await self._call_store(store, "DescribeStream", describe, None)
        return proto.DescribeStreamResponse.FromString(answer)

    def _store(self, ref: models.StreamRef[Any]) -> temporalio.streams.StreamStore:
        config = self._stream_config()
        if config is None:
            raise self._fail_task(
                ValueError(
                    "Worker or Replayer has no stream_config, which every "
                    "Stream call requires, also in a replay."
                )
            )
        try:
            return config._store_for(ref, self._instance._info.namespace)
        except Exception as err:
            raise self._fail_task(err)

    def resolve_append(
        self, job: temporalio.bridge.proto.workflow_activation.ResolveStreamAppend
    ) -> None:
        future = self._appends.pop(job.seq, None)
        if future is None:
            raise RuntimeError(f"Failed finding Stream append for sequence {job.seq}")
        # Core completes writes even after their caller is cancelled.
        if future.done():
            return
        if job.HasField("failed"):
            future.set_exception(self._error(job.failed))
        else:
            future.set_result(job.appended)

    def _error(self, failure: temporalio.api.failure.v1.Failure) -> BaseException:
        instance = self._instance
        return _stream_error_from_failure(failure) or (
            instance._context_free_failure_converter.from_failure(
                failure, instance._context_free_payload_converter
            )
        )

    async def _call_store(
        self,
        store: temporalio.streams.StreamStore,
        operation: str,
        request: google.protobuf.message.Message,
        request_id: str | None,
    ) -> bytes:
        """Run a create or a describe as a Local Activity, and return its encoded
        response.
        """
        instance = self._instance
        activity = instance._outbound.start_local_activity(
            StartLocalActivityInput(
                activity=_STORE_CALL_ACTIVITY,
                args=(operation, store.name(), request.SerializeToString(), request_id),
                activity_id=None,
                # Half the task timeout ends a hung call before the Workflow Task
                # heartbeats, and an outage fails the task immediately, so neither
                # writes to History.
                schedule_to_close_timeout=instance._info.task_timeout / 2,
                schedule_to_start_timeout=None,
                start_to_close_timeout=None,
                retry_policy=temporalio.common.RetryPolicy(maximum_attempts=1),
                local_retry_threshold=None,
                cancellation_type=temporalio.workflow.ActivityCancellationType.TRY_CANCEL,
                headers={},
                summary=None,
                arg_types=None,
                ret_type=None,
            )
        )
        # Nothing awaits the Activity once Workflow code cancels its call, so read its
        # error here, or asyncio logs it as never retrieved.
        activity.add_done_callback(lambda done: done.cancelled() or done.exception())
        try:
            return await _wait(activity)
        except temporalio.exceptions.FailureError as err:
            # A Store refusal comes as the failure of the attempt. A timeout comes
            # inside an Activity failure, which has no Stream details.
            error = _stream_error_from_failure(err.failure) if err.failure else None
            if (
                error is None
                or error.reason
                == StreamErrorReason.STREAM_ERROR_REASON_STORE_UNAVAILABLE
            ):
                # Workflow code could catch an error of this call, so fail the task and
                # keep it out of History, as for an outage during an append.
                outage = RuntimeError(f"Stream Store call {operation} failed")
                outage.__cause__ = err
                raise self._fail_task(outage)
            raise error from err

    def _fail_task(self, error: Exception) -> Exception:
        """Fail the Workflow Task with ``error``, even if Workflow code catches it.

        Otherwise the task could complete, and History would record a call that no
        Store served.
        """
        self.task_error = self._instance._current_activation_error = error
        return error

    def _stream_config(self) -> temporalio.streams.StreamConfig | None:
        functions = self._instance._extern_functions
        return cast(
            Callable[[], temporalio.streams.StreamConfig | None],
            functions["__temporal_stream_config"],
        )()


async def _wait(result: asyncio.Future[_T]) -> _T:
    """Wait for the result of a call. A cancel of the caller ends the wait
    immediately and cancels ``result``.

    Core still finishes an append that it has started, and the SDK drops its result
    when it comes.
    """
    try:
        # `await result` would pass the cancel on to a Local Activity, and then wait
        # for the Activity to end.
        await asyncio.wait([result])
    except asyncio.CancelledError:
        result.cancel()
        raise
    return result.result()


class _StreamCall(temporalio.workflow.NexusOperationHandle[OutputT]):
    """The handle of a Workflow Stream call, which is done when Workflow code gets
    the handle.
    """

    def __init__(self, result: OutputT) -> None:
        self._result = result

    @property
    def operation_token(self) -> str | None:
        return None

    def __await__(self) -> Generator[Any, Any, OutputT]:
        yield from ()
        return self._result

    def cancel(self) -> bool:
        return False


@temporalio.activity.defn(name=_STORE_CALL_ACTIVITY)
async def _stream_store_call(  # pyright: ignore[reportUnusedFunction]
    operation: str, store: str, request: bytes, request_id: str | None
) -> bytes:
    """Run a create or a describe of Workflow code as a Local Activity.

    The create result has the ref with the selected Store's name, so a replay keeps
    the same ref.
    """
    info = temporalio.activity.info()
    if not info.is_local or operation not in ("CreateStream", "DescribeStream"):
        raise temporalio.exceptions.ApplicationError(
            f"{_STORE_CALL_ACTIVITY} is an Activity of the SDK, which only runs "
            "a create or a describe of a Stream as a Local Activity",
            non_retryable=True,
        )
    stream_config = temporalio.activity.client()._config["stream_config"]
    if stream_config is None:
        raise ValueError("Client of this Worker has no stream_config.")
    response = await _call_operation(
        stream_config._store(store), operation, request, request_id
    )
    if isinstance(response, proto.CreateStreamResponse):
        stream_id = proto.CreateStreamRequest.FromString(request).stream_id
        response = sdk.CreateStreamResponse(
            stream_ref=sdk.StreamRef(id=stream_id, store=store),
            created=response.created,
        )
    return response.SerializeToString()


def _stream_error_from_failure(
    failure: temporalio.api.failure.v1.Failure,
) -> StreamError | None:
    """Return the ``StreamError`` of a failure with Stream details, or ``None``.

    Core writes the details as binary, and the default converter writes them as
    JSON, so this reads both encodings.
    """
    details = temporalio.api.stream.v1.StreamErrorDetails()
    for payload in failure.application_failure_info.details.payloads:
        if payload.metadata.get("messageType") != details.DESCRIPTOR.full_name.encode():
            continue
        if payload.metadata.get("encoding") == b"json/protobuf":
            try:
                google.protobuf.json_format.Parse(payload.data, details)
            except google.protobuf.json_format.ParseError:
                # The JSON has a reason by a name that this SDK doesn't know.
                pass
        else:
            details.ParseFromString(payload.data)
        reason = details.reason
        if reason not in StreamErrorReason.values():
            reason = StreamErrorReason.STREAM_ERROR_REASON_UNSPECIFIED
        error = StreamError(failure.message, reason=reason)
        error._failure = failure
        return error
    return None


def _for_core(
    stream_config: temporalio.streams.StreamConfig | None,
) -> tuple[
    set[str],
    tuple[int, int, int] | None,
    temporalio.streams._store._SettingsForCore | None,
]:
    if stream_config is None:
        return set(), None, None
    return (
        {store.name() for store in stream_config.stores},
        stream_config._limits(),
        stream_config._settings_for_core(),
    )


def _bridge_streams(  # pyright: ignore[reportUnusedFunction]
    stream_config: Callable[[], temporalio.streams.StreamConfig | None],
) -> temporalio.bridge.streams.WorkerStreams:
    """Give Core a caller for each Store. A caller finds its Store at each call, so
    a Worker's new client takes effect for later calls.
    """

    def store(name: str) -> temporalio.streams.StreamStore:
        current = stream_config()
        assert current
        return current._store(name)

    names, limits, settings = _for_core(stream_config())
    default_settings, store_settings = settings or (None, ())
    return temporalio.bridge.streams.WorkerStreams(
        limits=limits,
        settings=default_settings,
        store_settings=list(store_settings),
        stores=[
            (name, _StoreCaller(functools.partial(store, name)))
            for name in sorted(names)
        ],
    )


def _check_stream_swap(  # pyright: ignore[reportUnusedFunction]
    existing: temporalio.streams.StreamConfig | None,
    new: temporalio.streams.StreamConfig | None,
) -> None:
    names, limits, _ = _for_core(existing)
    new_names, new_limits, _ = _for_core(new)
    if new_names != names:
        raise ValueError(
            "New client does not have the Stream Stores of the existing client"
        )
    if new_limits != limits:
        raise ValueError(
            "New client does not have the Stream limits of the existing client"
        )
    if _store_settings(existing, names) != _store_settings(new, names):
        raise ValueError(
            "New client does not have the Stream Store settings of the existing client"
        )


def _store_settings(
    stream_config: temporalio.streams.StreamConfig | None, names: set[str]
) -> dict[str, temporalio.streams._store._SettingsMillis]:
    """Return the settings that Core uses for each Store, by Store name."""
    if stream_config is None:
        return {}
    default = stream_config.default_store_settings
    return {
        name: stream_config.store_settings.get(name, default)._millis()
        for name in names
    }
