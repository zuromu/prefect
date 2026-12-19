"""
Orchestration rules related to instrumenting the orchestration engine for Prefect
Observability
"""

from __future__ import annotations

import asyncio

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, SessionTransaction

from prefect.server.database import orm_models
from prefect.server.events.clients import PrefectServerEventsClient
from prefect.server.events.schemas.events import Event
from prefect.server.models.events import (
    TRUNCATE_STATE_MESSAGES_AT,
    flow_run_state_change_event,
    truncated_to,
)
from prefect.server.orchestration.rules import (
    FlowOrchestrationContext,
    FlowRunUniversalTransform,
    OrchestrationContext,
)
from prefect.server.schemas import core
from prefect.utilities.asyncutils import create_task, run_coro_as_sync

#: Events waiting for the session's transaction to commit, on
#: ``session.sync_session.info``. An automation triggered by a state event can
#: read the flow run it names, so the event must not go out before the row it
#: describes is visible to other connections.
_PENDING_STATE_EVENTS = "prefect_pending_flow_run_state_events"


class InstrumentFlowRunStateTransitions(FlowRunUniversalTransform):
    """When a Flow Run changes states, fire a Prefect Event for the state change"""

    async def after_transition(
        self, context: OrchestrationContext[orm_models.FlowRun, core.FlowRunPolicy]
    ) -> None:
        if not context.proposed_state or not context.validated_state:
            return

        if not isinstance(context, FlowOrchestrationContext):
            return

        initial_state = (
            context.initial_state.model_copy() if context.initial_state else None
        )
        validated_state = context.validated_state.model_copy()

        # Guard against passing large state payloads to arq
        if initial_state and context.initial_state:
            initial_state.timestamp = context.initial_state.timestamp
            initial_state.message = truncated_to(
                TRUNCATE_STATE_MESSAGES_AT, initial_state.message
            )
        if validated_state:
            validated_state.timestamp = context.validated_state.timestamp
            validated_state.message = truncated_to(
                TRUNCATE_STATE_MESSAGES_AT, validated_state.message
            )

        assert isinstance(context.session, AsyncSession)

        state_event = await flow_run_state_change_event(
            session=context.session,
            occurred=validated_state.timestamp,
            flow_run=context.run,
            initial_state_id=initial_state.id if initial_state else None,
            initial_state=initial_state,
            validated_state_id=validated_state.id,
            validated_state=validated_state,
        )
        _emit_on_commit(context.session, state_event)


def _emit_on_commit(session: AsyncSession, state_event: Event) -> None:
    """Emit ``state_event`` once ``session``'s transaction commits.

    The event is built inside the transaction (it reads the run's related
    resources), but published after it: an automation acting on the event can
    then find the flow run it names. A rollback drops it.
    """
    sync_session = session.sync_session
    pending = sync_session.info.get(_PENDING_STATE_EVENTS)
    if pending is None:
        pending = sync_session.info[_PENDING_STATE_EVENTS] = []
        event.listen(sync_session, "after_commit", _flush_pending_state_events)
        event.listen(sync_session, "after_soft_rollback", _discard_pending_state_events)
    pending.append(state_event)


def _flush_pending_state_events(sync_session: Session) -> None:
    pending: list[Event] = sync_session.info.get(_PENDING_STATE_EVENTS, [])
    if not pending:
        return
    queued = list(pending)
    pending.clear()

    async def emit(events: list[Event]) -> None:
        async with PrefectServerEventsClient() as client:
            for state_event in events:
                await client.emit(state_event)

    # This listener runs inside `session.commit()`, so it cannot await the
    # emission itself; schedule it on the running loop instead.
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        run_coro_as_sync(emit(queued))
    else:
        create_task(emit(queued))


def _discard_pending_state_events(
    sync_session: Session, previous_transaction: SessionTransaction
) -> None:
    sync_session.info.get(_PENDING_STATE_EVENTS, []).clear()
