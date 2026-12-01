"""Serverless tests of the tasks of a Workflow instance."""

import asyncio
import gc
import warnings

import temporalio.workflow as workflow
from temporalio._workflow_context import _WorkflowLogicFlag
from temporalio.bridge.proto.workflow_activation import (
    InitializeWorkflow,
    RemoveFromCache,
    ResolveActivity,
    SignalWorkflow,
    WorkflowActivation,
    WorkflowActivationJob,
)
from temporalio.bridge.proto.workflow_completion import WorkflowActivationCompletion
from tests.worker.test_child_workflow_versioning import _create_instance


@workflow.defn
class WaitingWorkflow:
    @workflow.run
    async def run(self) -> None:
        await workflow.wait_condition(lambda: False)

    @workflow.signal
    async def signal(self) -> None:
        pass


async def test_a_failed_activation_leaves_no_unawaited_signal_coroutine() -> None:
    instance = _create_instance(WaitingWorkflow)

    async def activate(*jobs: WorkflowActivationJob) -> WorkflowActivationCompletion:
        # A single batch applies every job before any task of the activation runs.
        flags = [_WorkflowLogicFlag.PROCESS_WORKFLOW_ACTIVATION_JOBS_AS_SINGLE_BATCH]
        activation = WorkflowActivation(jobs=jobs, available_internal_flags=flags)
        return await asyncio.to_thread(instance.activate, activation)

    await activate(WorkflowActivationJob(initialize_workflow=InitializeWorkflow()))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        # The result of an Activity that the Workflow never started fails the
        # activation after the Signal job made its task.
        failed = await activate(
            WorkflowActivationJob(signal_workflow=SignalWorkflow(signal_name="signal")),
            WorkflowActivationJob(resolve_activity=ResolveActivity(seq=1)),
        )
        assert failed.HasField("failed")
        evicted = await activate(
            WorkflowActivationJob(remove_from_cache=RemoveFromCache())
        )
        assert evicted.HasField("successful")
        gc.collect()
    assert not [w for w in caught if "never awaited" in str(w.message)]
