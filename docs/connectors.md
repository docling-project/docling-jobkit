# Writing a connector

A **connector** lets docling-jobkit read documents from (source) or write results
to (target) a storage system. Connectors are discovered as plugins, so a new one
works identically when you test it locally with the CLI and when it runs on
distributed compute (Ray / RQ), with no changes to the core dispatch or export
code.

This guide uses small source and target examples.

## How dispatch works

- Every connector has a **config model** — a small `pydantic` model with a
  `Literal` `kind` field that identifies it in YAML/JSON.
- Every connector has a **processor** — a subclass of `BaseSourceProcessor` or
  `BaseTargetProcessor` that does the actual I/O.
- A processor declares which config models it handles via `get_config_types()`.
- Internal tasks validate source configs by `kind` through this registry and retain
  the exact concrete model across serialization.
- The pluggy-based factory (`docling_jobkit.connectors.connector_factory`) keys a
  registry on the config type and instantiates the right processor from a config
  object — `get_source_processor()` / `get_target_processor()` are thin wrappers
  over it.
- Connectors are found through the `docling_jobkit` setuptools entry-point group.
- Built-ins keep their processors, helpers, connector-owned models, and custom
  errors together under `docling_jobkit.connectors.<connector>`; core modules
  import only the shared contracts and factories.

## Checklist

### 1. Config model with a `kind`

```python
from typing import Literal
from pydantic import BaseModel

class OneDriveTarget(BaseModel):
    kind: Literal["onedrive"] = "onedrive"
    drive_id: str
    folder: str = ""
```

The `kind` must be one non-empty string `Literal`, its default must match that
literal, and it must be unique within its registry. Source and target registries
are separate, so a source and target may share a `kind`. Source configs must be
JSON-compatible. Connectors intended for docling-serve must also support Pydantic
JSON Schema generation.

### 2. Processor subclass

Implement the base abstract methods and `get_config_types()`. **Import heavy or
optional SDKs inside methods, not at module top**, so listing the class in a
plugin module stays import-safe even when the SDK isn't installed. This also
matters because chunks are shipped between processes fetcher-stripped: each worker
reconstructs its own processor from the config and fetches lazily.

```python
from pydantic import BaseModel
from docling_jobkit.connectors.target_processor import BaseTargetProcessor

class OneDriveTargetProcessor(BaseTargetProcessor):
    def __init__(self, target: OneDriveTarget):
        super().__init__()
        self._target = target

    @classmethod
    def get_config_types(cls) -> tuple[type[BaseModel], ...]:
        return (OneDriveTarget,)

    def _initialize(self) -> None:
        from onedrive_sdk import Client          # lazy import
        self._client = Client(self._target.drive_id)

    def _finalize(self) -> None:
        ...

    def upload_file(self, filename, target_filename, content_type) -> None:
        self._client.upload(self._target.folder, target_filename, open(filename, "rb"))

    def upload_object(self, obj, target_filename, content_type) -> None:
        self._client.upload(self._target.folder, target_filename, obj)
```

Source connectors subclass `BaseSourceProcessor`. The supported plugin surface is:

- `get_config_types()` and the normal constructor;
- `_initialize()`, `_finalize()`, and `_fetch_documents()`;
- `_list_document_ids()` plus `_fetch_document_by_id()` when connector-native
  chunking is supported;
- optional `iterate_converter_sources()` when the converter should receive
  something other than materialized `DocumentStream` values;
- optional `converter_headers()` for converter-side HTTP fetching; and
- optional `is_expandable(config)`, which defaults conservatively to `True`.

```python
from io import BytesIO
from typing import Iterator, Literal

from pydantic import BaseModel
from docling_core.types.io import DocumentStream
from docling_jobkit.connectors.source_processor import BaseSourceProcessor


class ArchiveSource(BaseModel):
    kind: Literal["archive"] = "archive"
    archive_id: str


class ArchiveSourceProcessor(BaseSourceProcessor[ArchiveSource, str]):
    @classmethod
    def get_config_types(cls) -> tuple[type[BaseModel], ...]:
        return (ArchiveSource,)

    def _initialize(self) -> None:
        from archive_sdk import Client  # optional dependency: import lazily

        self.client = Client()

    def _finalize(self) -> None:
        self.client.close()

    def _fetch_documents(self, *, max_file_size=None) -> Iterator[DocumentStream]:
        del max_file_size
        for name, content in self.client.download(self.source.archive_id):
            yield DocumentStream(name=name, stream=BytesIO(content))
```

See `connectors/s3/source_processor.py` for connector-native chunking. The in-test fake
source connector exercises this same registration, task round-trip, dispatch,
and expansion contract.

### 3. Plugin module

Expose `source_connectors()` and/or `target_connectors()` callables returning the
classes. Keep the imports inside the functions.

```python
# my_pkg/plugin.py
def target_connectors():
    from my_pkg.onedrive import OneDriveTargetProcessor
    return {"target_connectors": [OneDriveTargetProcessor]}

def source_connectors():
    from my_pkg.archive import ArchiveSourceProcessor
    return {"source_connectors": [ArchiveSourceProcessor]}
```

### 4. Entry point

Register the plugin module under the `docling_jobkit` group in your package's
`pyproject.toml`:

```toml
[project.entry-points.docling_jobkit]
my_onedrive = "my_pkg.plugin"
```

After installing your package, the connector is discoverable.

### 5. Enable external plugins

External (non–docling-jobkit) plugins load only when external plugins are allowed:

- **CLI:** `docling-jobkit-local convert config.yaml --allow-external-plugins`
  (and the multiproc CLI likewise). The config then validates `kind: onedrive`
  from YAML.
- **Local and Ray orchestrators:** set `allow_external_plugins=True` on the
  converter-manager config.
- **RQ:** set `allow_external_plugins=True` on `RQOrchestratorConfig` in both the
  submitter and worker process. Task resolution uses that explicit policy; it does
  not mutate the global `Task` model.

API and worker processes must install compatible versions of the same connector
package. Pluggy imports installed entry-point modules before jobkit applies the
`docling_jobkit.*` module-prefix eligibility filter. Therefore
`allow_external_plugins=False` prevents external connectors from being registered
and used, but it is not a sandbox: deployment operators must trust every installed
Python plugin package.

## Server identity is refused for task input

Task coordinates come from a client. They are separate from the operator
configuration, such as `presigned_config`. A source or target must therefore carry
its own credentials. Without them, the connector would act with the identity of the
server (default credential chain, workload identity, instance role, or credential
files on the server), and `get_source_processor` and `get_target_processor` refuse
it.

The built-in connectors with such a fallback are `s3`, `google_cloud_storage`,
`google_drive` (`credentials_path` and `token_path` are files on the server),
`azure_blob`, `opensearch_doc`, and `opensearch_chunks` (`aws_iam` without static
keys). The other built-in connectors always need their own credentials or use none.

If your connector has such a fallback, override `uses_server_identity`:

```python
    @classmethod
    def uses_server_identity(cls, config: BaseModel) -> bool:
        return isinstance(config, MyConfig) and config.api_key is None
```

The operator can opt in with `allow_server_identity_for_tasks=True` on
`DoclingConverterManagerConfig` (local and Ray) or on `RQOrchestratorConfig` (RQ).

> **Security risk:** with the opt-in, each client can read and write everything that
> the server identity can reach. This can include the managed artifacts of other
> tenants. The client also selects the endpoint, so temporary session tokens can go
> to a host that the client controls. Enable it only if you trust all clients with
> that access, and give the identity the minimum permissions.

The `docling-jobkit` CLI commands always permit the server identity, because the
operator writes the job configuration. Managed presigned storage is not affected.

## Restricting targets per orchestrator

An orchestrator can declare which target kinds it accepts via
`allowed_target_kinds` on its config (e.g. `RayOrchestratorConfig`,
`RQOrchestratorConfig`, `LocalOrchestratorConfig`). A submission with a
disallowed target kind fails fast at `enqueue` with `TargetNotAllowedError`.
`None` (the default) allows every registered target. This is how a distributed
deployment can, for example, forbid `local_path` targets that only make sense on
a single machine.

## Optional dependencies

A connector whose SDK is an optional extra registers itself only when that SDK
imports (`_register_if_available` in `connectors/plugins/defaults.py`); otherwise
it is skipped with an INFO log and its `kind` is simply unknown. The database and
streaming targets are all in this group:

| `kind` | extra | notes |
|---|---|---|
| `opensearch_doc`, `opensearch_chunks` | `opensearch` | one indexed document per document / per chunk |
| `astradb_chunks` | `astradb` | |
| `kafka_chunks` | `kafka` | one Kafka message per chunk |

(The cloud-storage connectors — `azure`, `gdrive`, `gcloudstorage`, `sharepoint`
— work the same way.)

**Install the extra on every process that enqueues *and* every process that
dequeues.** `Task` targets validate through a discriminated union built from the
*locally registered* connectors, so a worker without the extra pops the task off
the queue and then fails to validate it (Ray's `dequeue_task` in
`orchestrators/ray/redis_helper.py` does `lpop` before `validate_task_json`).
Watch for this when the API pod and the worker image differ: `confluent-kafka`
is a compiled wheel with manylinux, macOS and Windows builds but **no musllinux
build**, so an Alpine-based worker cannot install what a Debian-based API pod
can.

## Memory note

Documents are fetched one at a time as the converter pulls them (see
`open_chunk_sources`), and each result is released immediately after its artifacts
are uploaded (see `export_documents_to_target`). Keep your source connector's
`fetch_converter_source_by_ref` streaming a single document per call rather than
materializing whole batches, so per-worker memory stays flat regardless of batch
size.

A target's own client can break that contract with buffers Python never sees.
The Kafka producer is the case in point: `produce()` memcpy's each message into
librdkafka's internal queues inside the worker process and returns before the
broker has seen anything, so the queue is *native* memory — invisible to
`tracemalloc` — stacked on top of the models and the `DoclingDocument`, and an
overrun surfaces as an OOMKill with no Python traceback. librdkafka's own
defaults allow 1 GiB / 100 000 messages; `kafka_chunks` therefore ships bounded
defaults (`queue_max_kbytes: 65536`, `queue_max_messages: 10000`) and flushes at
the end of every document. If your connector wraps a client that buffers, bound
it explicitly and expose the bound as a config field.
