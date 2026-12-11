# docling-jobkit

This file gives guidance to AI coding agents that work in this repository.

## Communication

Use ASD-STE100 Simplified Technical English when you communicate with the user.
Use short sentences, active voice, and consistent terms. Keep code identifiers,
API names, and quoted source text exact. State the result and any limits clearly.

## Project overview

docling-jobkit is a Python library and CLI that runs Docling conversion jobs. It
contains the converter manager, the job engines (local, RQ, Ray), and connectors
for sources and targets. docling-serve is its main user.

## Where a change belongs

| Change | Repository |
| --- | --- |
| Conversion result, parsing, backends, models | docling |
| Export and serialization, `DoclingDocument` | docling-core |
| Request options, task status values, response models | docling (`docling/datamodel/service`) |
| Endpoints, settings and env vars, auth, policy, UI, images | docling-serve |
| Converter manager, preset registries, engines, connectors, source processing, results | docling-jobkit |

- Do not define a public response model in this repository for docling-serve to return.
  Add it to `docling.datamodel.service`.
- For a change across repositories, the order is docling, then docling-jobkit, then
  docling-serve. Wait for the upstream release and raise the lower bound. Do not use
  `hasattr`, `getattr`, or skip markers for an unreleased upstream API.

## Before you start

- Reproduce the problem on the current `main`. Search open and merged PRs and issues.
- For a new feature or connector, an issue must exist and a maintainer must agree to the design.

## Project structure

```text
docling_jobkit/convert/manager.py      # DoclingConverterManager(Config), preset registries
docling_jobkit/orchestrators/{local,rq,ray}/  # job engines
docling_jobkit/connectors/<name>/      # source and target connectors
docling_jobkit/datamodel/              # internal task models
docling_jobkit/cli/                    # CLI
dev/                                   # example configs, local helpers
tests/                                 # pytest suite
```

## Key commands

```bash
uv sync --frozen --all-extras         # install the dev environment
uv run prek run --all-files           # all hooks: ruff, ty, lock
uv run pytest tests/<file>.py         # targeted tests
```

The RQ tests need Redis and a running worker:

```bash
docker run -d --name redis -p 6379:6379 redis
uv run python docling_jobkit/orchestrators/rq/worker.py
```

## Design rules

- Keep behavior the same on the local, RQ, and Ray engines. Put source handling in the
  source processors, not in one engine.
- Use names that keep one meaning across engines. For example, `max_task_retries`
  means "retry the whole task". Do not reuse it for a narrower retry.
- A new model stage uses the preset scheme in `DoclingConverterManagerConfig`:
  `default_<stage>_preset`, `allowed_<stage>_presets`, `custom_<stage>_presets`,
  `allow_custom_<stage>_config` (default `False`), and a registry in
  `_build_preset_registries()`. Validate the default preset when the manager is built,
  so a bad value fails at startup and does not break other formats.
- A new option must not change the behavior of existing deployments by default.
- Connectors: put the dependency in an optional extra and import it lazily. Use only
  dependencies with an MIT-compatible license.
- Do not block the event loop in code that docling-serve calls from async code.

## Security: requests and sources are not trusted

Documents follow the Docling threat model. Connector configuration and options that
come from a client request are not trusted.

- Every HTTP request that jobkit makes for a source must obey the private-address check.
- Do not accept a server file path (token file, credentials file, local path) from a
  request unless the operator configures an allowed root. Resolve it and check containment.
- Write files only inside the task work directory. Use names that you generate, not
  names from the document or the request.
- Clamp numeric options, such as page ranges, before you use them.
- Enforce size limits before you read a file into memory.
- Do not put credentials or presigned URLs in task metadata, results, errors, or logs.
- Add a test with a hostile input for each guard. The test must fail without the guard.
- Do not report a vulnerability in a public issue or PR. Use private vulnerability reporting.

## Code standards

Follow the code standards in Docling's `AGENTS.md`: typed public APIs, Pydantic models
for contracts, `pathlib`, no attribute probing, no trivial or mock-heavy tests.

## Pull requests

- Title in Conventional Commits format. Sign off each commit (`git commit -s`).
- One concern per PR. In the PR description, state: behavior before and after, whether
  you reproduced the problem on `main`, why the change belongs in this repository, the
  commands you ran with results, and the checks not run.
- If docling-serve needs a matching change, link the serve PR or issue.

## Before finishing

Run `uv run prek run --all-files` and the tests for the behavior you changed. If you
changed engine code, run the tests for each engine that you touched. Do not describe a
skipped or failed check as passed.
