# Contributing to concord

Thanks for looking at concord. These guidelines exist to make it obvious where help
is useful and under what terms contributions are accepted.

## Ground rules & expectations

- Be kind and thoughtful. People come from different backgrounds and carry different
  ideas of "how open source is done" — listen before convincing.
- This project is released with a [Contributor Code of Conduct](./CODE_OF_CONDUCT.md).
  By participating, you agree to abide by its terms.
- If you open a pull request, you must sign the
  [Individual Contributor License Agreement](CLA-individual.md)
  by stating in a comment: *"I have read the CLA Document and I hereby sign the CLA"*.
  If you contribute on behalf of a company or other organisation, it signs the
  [Entity Contributor License Agreement](CLA-entity.md) as well - see below.
- Contributions are accepted under the [Apache License 2.0](./LICENSE), the licence
  this project is distributed under. Every source file carries an SPDX identifier;
  keep it.
- A contribution must pass the whole test suite. A change in behaviour comes with the
  test that pins it — see below.

## Intellectual property

By contributing, you certify that you wrote the contribution or otherwise have the
right to submit it under the Apache License 2.0, and you grant that licence to the
project. The signed CLA above is what records this. Nothing is merged without it.

The two agreements are FIWARE's harmonized Contributor License Agreements (Harmony,
Version 1.0) with their blanks filled in for concord; the other party ("We" or "Us") is
Seamless Middleware Technologies, S.L. (Seamware).

- **[Individual CLA](CLA-individual.md)** - every person who opens a pull request,
  signed with the comment above.
- **[Entity CLA](CLA-entity.md)** - a company or other organisation whose employees
  or contractors contribute on its behalf: signed by someone who can bind it, and sent
  by email to **coraine-support@seamware.com** (Seamware's one support address, for coraine and concord). One signature covers all its contributions.

### Work you do not own

If a contribution contains work whose copyright you (or your organisation) do not own -
code copied from another project, a generated file, an image - say so in the pull
request: name the work, its author and its licence, and where it comes from. It can be
accepted only under a licence compatible with the Apache License 2.0, and it keeps its
own copyright and licence notices.

## How to contribute

Search the [issues](https://github.com/SEAMWARE/concord/issues) and
[pull requests](https://github.com/SEAMWARE/concord/pulls) first — someone may have
raised the same idea.

- **Minor contribution** (a bug fix): open a pull request.
- **Major contribution** (a new feature, a change of behaviour): open an issue first,
  so the design can be discussed before anyone writes code.

Pull requests go against `main`. Keep a pull request to one subject; a commit
message says *why*, not only *what*.

A change a user would notice gets a [CHANGELOG](CHANGELOG.md) entry in the same pull
request - as a file of its own in [`changelog.d/`](changelog.d/README.md), not an edit of
`CHANGELOG.md`, so that pull requests do not conflict with each other over it.

## Code style

C style for the whole stack — the Cor-Libs, coraine and concord — is one
document: [`STYLE_GUIDE.md`](https://github.com/SEAMWARE-cor/corLibs/blob/main/STYLE_GUIDE.md)
in the `corLibs` umbrella. It covers includes, layout, naming, the corAlloc arenas,
the corTree rules and the concurrency invariants.

Read at least the first section before a first pull request. Every rule in it is
there because something went wrong without it, and most of them say what.

## Building and testing

Building concord is described in [`doc/building.md`](./doc/building.md), the tests in
[`doc/testing.md`](./doc/testing.md).

Two rules matter more than the rest:

- **A behaviour change carries its test.** A fix without a test that fails before it
  and passes after it is not finished. Say in the pull request how you saw it fail.
- **The suite must be green before a pull request.** `make test` runs it against a
  throwaway coraine broker ([corTest](https://github.com/SEAMWARE-cor/corTest) on the PATH);
  `make valgrind` runs it with concord under valgrind, where a leak or a memory error fails.

A new sink is a plugin under `plugins/<name>/` - [`doc/writing-a-sink.md`](./doc/writing-a-sink.md).

## Where the work is

[`doc/roadmap.md`](./doc/roadmap.md) is the public roadmap and the backlog in one: what is next, what is
not built yet, what is deferred by design, and why. It is the honest answer to "what needs doing".

## Reporting a bug

Open a [GitHub issue](https://github.com/SEAMWARE/concord/issues) with concord's version
(`concord --version`), the broker and its version, the options concord runs with, what it
wrote (or did not) and what you expected - and the lines of its log around it. A failing
test is the most useful bug report there is.
