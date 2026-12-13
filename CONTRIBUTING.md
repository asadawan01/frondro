# Contributing to frondro

Thank you for your interest in frondro. The project has one maintainer, who works on it on a best-effort basis.
Replies to issues and pull requests can take a while, and some proposals will be declined to keep the project small
enough for one person to look after.

Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).

## Ways to contribute

- **Issues.** Bug reports and feature requests are welcome. Use the issue forms; they ask for what is needed to
  reproduce a problem. Never paste secrets, tokens, passwords or credentials into an issue, and check logs for them
  before you paste.
- **Small pull requests.** Fixes, tests and documentation corrections are welcome as pull requests. For anything
  larger, such as a new feature, a change to the wire protocol or a new dependency, open an issue first so the design
  can be agreed before you write the code.
- **Security problems** are never reported in a public issue. See [SECURITY.md](SECURITY.md).

## Before you open a pull request

1. Install the tools listed under *Development* in the [README](README.md#development).
2. Run `make web-deps` and `make python-deps` once, then `make gates`. It runs every check the CI workflow runs except
   the secret scan, and it must pass.
3. Add or update tests for the behaviour you change.
4. Keep each pull request to one change.

## Pull request titles

Pull request titles follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/):
`<type>(<optional scope>): <summary>`, in the imperative, at most 72 characters. For example:
`fix(web): keep the log view scrolled to the end`. The types are `feat`, `fix`, `docs`, `refactor`, `perf`, `test`,
`build`, `ci`, `chore` and `revert`. The title becomes the commit subject on `main` and the line in the changelog.

## Sign off your commits (DCO)

Every commit carries a `Signed-off-by:` line, which certifies the
[Developer Certificate of Origin 1.1](https://developercertificate.org/): you wrote the change, or otherwise have the
right to submit it under the project's licence. Add it with `git commit -s`, using your real name and an e-mail
address you are happy to make public. To sign off commits you already made, run `git rebase --signoff main` and
force-push your branch. A pull request with commits that are not signed off cannot be accepted.

## How an accepted pull request reaches `main`

The maintainer develops frondro in a private repository and publishes it here through an export that copies the
public files. Your pull request is reviewed here. Once it is accepted, the maintainer applies it in the private
repository, and the export brings it to `main` as a commit that keeps you as its author. The pull request is then
closed with a link to that commit, rather than merged with GitHub's merge button.

Some code comments carry short references to the maintainer's planning notes. You do not need to add or update them.

## AI assistance

The maintainer builds frondro with an AI coding assistant, Claude. Commits written with its help carry a
`Co-Authored-By: Claude …` trailer, and those trailers stay in the public history. Contributions written with AI
tools are welcome on the same terms as any other: you must understand the change, test it and be able to sign it off
under the DCO. If an AI tool wrote a substantial part of your pull request, please say so in its description.

## Licence

By contributing, you agree that your contribution is released under the project's [MIT licence](LICENSE).
