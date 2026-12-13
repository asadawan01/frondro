"""The conversation layer (spec L2-M3-S09; L2 🔶10 choices 1 and 2): the thread's state, the turn router, the
`answer`, `lookup` and `brief` nodes, bounded context, free-scope inventory and the turn runner (D22).

`state`, `router`, `answer` and `lookup` register graph names; `history` and `inventory` are pure; `runner` runs one
turn for S08 and is never imported by a registering module.
"""
