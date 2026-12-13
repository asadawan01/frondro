"""The generated sre/v1 contract under the locked runtimes (spec L2-M3-P02 T7, AC6): importing it runs protobuf's
gencode/runtime version check and grpc's GRPC_GENERATED_VERSION check, so a half-bumped pin fails here."""

from observability.sre.v1 import investigator_pb2, investigator_pb2_grpc


def test_generated_contract_imports_and_round_trips() -> None:
    event = investigator_pb2.ConversationEvent(
        seq=1, time_unix_nano=2, turn_id="t1", answer_delta=investigator_pb2.AnswerDelta(text="hi")
    )
    back = investigator_pb2.ConversationEvent.FromString(event.SerializeToString())
    assert back == event
    assert back.WhichOneof("kind") == "answer_delta"
    assert callable(investigator_pb2_grpc.add_InvestigatorServiceServicer_to_server)
