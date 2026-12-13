# Security policy

## Supported versions

Fixes go to `main` and the latest release only.

## Reporting a vulnerability

Please do not open a public issue. Report the problem privately through GitHub's private vulnerability reporting:
open the repository's **Security** tab and choose **Report a vulnerability**, or go to
<https://github.com/asadawan01/frondro/security/advisories/new>.

Please include the version or commit you run, how frondro is deployed (one host or several), the steps to reproduce,
and what an attacker could do. The project has one maintainer, who answers on a best-effort basis. Once a fix is
released, the advisory is published with credit to you, unless you ask not to be named.

## Before you deploy

frondro is not hardened for exposure to the internet. Read [docs/security.md](docs/security.md) for what is enforced
and what is not, and replace the placeholder secrets the README names before anyone else can reach the host.
