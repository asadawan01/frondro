"""The ChatGPT plan provider: Sign in with ChatGPT, the credential file and the token lifecycle (spec L2-M3-S04).

Off by default (`SRE_LLM_PROVIDER=chatgpt_plan` turns it on). `sre-agent auth login` runs on the operator's PC
(login.py), `sre-agent auth import` puts the file on the VPS (credential.py), and the service refreshes one at a time
(session.py). Every OpenAI auth URL is fixed in code (endpoints.py) and every request goes through `httpx2`
(oauth.http_client). Nothing in this package imports the LLM client, which imports it.
"""
