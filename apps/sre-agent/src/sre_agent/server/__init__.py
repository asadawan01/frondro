"""The `sre/v1` gRPC server, its persistence and the event stream (spec L2-M3-S08; D1-D37).

One module per concern (D32): `store` (the event log and the conversation and turn rows, sync sqlite3), `order` (the
six ordering rules, enforced at append), `hub` (bounded subscribers), `runs` (LangGraph tasks to NodeStarted and
NodeFinished), `host` (turns: the cap, the open-turn rule, cancel, resume, delete, recovery and retention), `service`
(the ten RPCs), `secret` (the shared secret on every call), `layout` (GetGraph), `checkpoints` (the LangGraph saver)
and `runtime` (assembly and `serve`). grpc, LangGraph and aiosqlite are imported only inside this package, which
`serve` imports lazily (D-238).
"""
