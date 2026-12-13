"""The ten `InvestigatorService` RPCs (spec L2-M3-S08 §6.10, §6.5; D4, D5, D9, D15, D23; P02 §6.3; D-241, D-242).

Validation and status mapping only: the host owns turns, the store owns rows, the hub owns live delivery. `Attach`
subscribes and reads `last_seq` in one synchronous step, replays up to that seq from the store, then follows the live
subscriber, so nothing is missed or repeated; it never ends on its own. `SendMessage` follows its own turn until its
TurnFinished or Paused; closing either stream only unsubscribes. A stream that falls behind its buffer ends
RESOURCE_EXHAUSTED naming the seq to re-attach from (D15); a deleted conversation ends `Attach` NOT_FOUND. Every
`Refusal` becomes its status; a detail is for people and never carries the secret.
"""

from collections.abc import AsyncIterator
from typing import Any, Final

import grpc
from grpc import aio

from observability.sre.v1 import investigator_pb2 as pb
from observability.sre.v1 import investigator_pb2_grpc as pb_grpc
from sre_agent.conversation.runner import subject_of
from sre_agent.llm.client import LLMClient
from sre_agent.server.host import Refusal, TurnHost
from sre_agent.server.hub import Gone, Hub, Lagged, Subscriber
from sre_agent.server.store import Store

REPLAY_PAGE: Final = 256
CONTEXT_REFUSED: Final = "a conversation context needs a host id, a 64-character container id and an ordered range"

Context = aio.ServicerContext[Any, Any]


class Service(pb_grpc.InvestigatorServiceServicer):
    def __init__(self, host: TurnHost, store: Store, hub: Hub, graph: pb.Graph, llm: LLMClient) -> None:
        self._host = host
        self._store = store
        self._hub = hub
        self._graph = graph
        self._llm = llm

    async def _follow(self, sub: Subscriber, conversation_id: str, context: Context) -> pb.ConversationEvent:
        try:
            return await sub.next()
        except Lagged as lag:
            buffer = sub.buffer
            await context.abort(
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                f"fell behind its buffer of {buffer} events; re-attach from seq {lag.seq}",
            )
        except Gone:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"conversation {conversation_id} was deleted")

    async def CreateConversation(
        self, request: pb.CreateConversationRequest, context: Context
    ) -> pb.CreateConversationResponse:
        conversation_context: pb.ConversationContext | None = None
        if request.HasField("context"):
            conversation_context = request.context
            if not (conversation_context.HasField("container") and conversation_context.HasField("range")):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, CONTEXT_REFUSED)
            try:
                subject_of(conversation_context)
            except ValueError:  # pydantic's ValidationError included
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, CONTEXT_REFUSED)
        return pb.CreateConversationResponse(conversation=self._store.create(conversation_context))

    async def SendMessage(
        self, request: pb.SendMessageRequest, context: Context
    ) -> AsyncIterator[pb.SendMessageResponse]:
        conversation_id = request.conversation_id
        try:
            _, sub = self._host.start(conversation_id, request.text)
        except Refusal as refusal:
            await context.abort(refusal.code, refusal.detail)
        try:
            while True:
                event = await self._follow(sub, conversation_id, context)
                yield pb.SendMessageResponse(event=event)
                if event.WhichOneof("kind") in ("turn_finished", "paused"):
                    return
        finally:
            self._hub.unsubscribe(conversation_id, sub)

    async def Attach(self, request: pb.AttachRequest, context: Context) -> AsyncIterator[pb.AttachResponse]:
        conversation_id = request.conversation_id
        conv = self._store.conversation(conversation_id)
        if conv is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"no conversation {conversation_id}")
        start, cutoff = max(request.from_seq, 1), conv.last_seq
        if start > cutoff + 1:
            await context.abort(
                grpc.StatusCode.OUT_OF_RANGE,
                f"from_seq {request.from_seq} is beyond the conversation's last seq {cutoff} + 1",
            )
        sub = self._hub.subscribe(
            conversation_id, cutoff=cutoff, turn_id=None, buffer=self._host.bounds.subscriber_buffer
        )
        try:
            seq = start
            while seq <= cutoff:
                page = self._store.events(conversation_id, seq, cutoff, REPLAY_PAGE)
                if not page:
                    break  # deleted during the replay: next() raises Gone (§7 gotcha 15)
                for event in page:
                    yield pb.AttachResponse(event=event)
                seq = page[-1].seq + 1
            while True:
                yield pb.AttachResponse(event=await self._follow(sub, conversation_id, context))
        finally:
            self._hub.unsubscribe(conversation_id, sub)

    async def CancelTurn(self, request: pb.CancelTurnRequest, context: Context) -> pb.CancelTurnResponse:
        try:
            turn = await self._host.cancel(request.conversation_id, request.turn_id)
        except Refusal as refusal:
            await context.abort(refusal.code, refusal.detail)
        return pb.CancelTurnResponse(turn=turn)

    async def ResumeTurn(self, request: pb.ResumeTurnRequest, context: Context) -> pb.ResumeTurnResponse:
        try:
            turn = self._host.resume(request.conversation_id, request.turn_id)
        except Refusal as refusal:
            await context.abort(refusal.code, refusal.detail)
        return pb.ResumeTurnResponse(turn=turn)

    async def GetConversation(self, request: pb.GetConversationRequest, context: Context) -> pb.GetConversationResponse:
        conv = self._store.conversation(request.conversation_id)
        if conv is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"no conversation {request.conversation_id}")
        return pb.GetConversationResponse(conversation=conv, turns=self._store.turns(request.conversation_id))

    async def ListConversations(
        self, request: pb.ListConversationsRequest, context: Context
    ) -> pb.ListConversationsResponse:
        bounds = self._host.bounds.list
        size = min(request.page_size or bounds.default_page, bounds.max_page)
        try:
            page, token = self._store.page(size, request.page_token)
        except ValueError as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        return pb.ListConversationsResponse(conversations=page, next_page_token=token)

    async def DeleteConversation(
        self, request: pb.DeleteConversationRequest, context: Context
    ) -> pb.DeleteConversationResponse:
        try:
            await self._host.delete(request.conversation_id)
        except Refusal as refusal:
            await context.abort(refusal.code, refusal.detail)
        return pb.DeleteConversationResponse()

    async def GetGraph(self, request: pb.GetGraphRequest, context: Context) -> pb.GetGraphResponse:
        return pb.GetGraphResponse(graph=self._graph)

    async def GetProviderStatus(
        self, request: pb.GetProviderStatusRequest, context: Context
    ) -> pb.GetProviderStatusResponse:
        return pb.GetProviderStatusResponse(status=self._llm.status())
