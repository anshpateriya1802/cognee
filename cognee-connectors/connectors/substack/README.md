# cognee-connector-substack

A Substack data-source connector for [cognee](https://github.com/topoteretes/cognee): sync a
publication's RSS feed into memory, incrementally, with forget-on-delete.

It exposes a `dlt` source you hand to `cognee.remember(...)`, reusing cognee's existing DLT
ingestion path. Every post becomes one text document that goes through normal chunking and LLM
graph extraction.

Substack publishes every post as RSS at `https://<publication>.substack.com/feed` with no auth,
so this connector is a **local** provider: there is no account, no token, no OAuth flow and no
webhook. The package carries the provider's connection contract (`CONNECTOR`, a local descriptor
on `cognee-connectors-core`), so a host's catalog can name the provider.

## Install

```bash
pip install cognee-connector-substack             # the connector and its DLT source
pip install "cognee-connector-substack[cognee]"   # plus cognee itself, which runs the sync
```

## Requirements

cognee 1.6.5 or later whose ingestion reads per-row node sets and structure
(`DOCUMENT_SYNC_VERSION` 3, cognee 1.6.6rc1 or later; the source refuses an older one when it is
built, before it reads anything). There is no account and no token: the feed is public and the
connector fetches it over plain HTTPS. It parses the feed with `feedparser` (fetched with
`httpx`, a dependency of `cognee-connectors-core[dlt]`), which the package declares.

**SDK only.** The connector has no entry in cognee's integration provider table
(`cognee/modules/integrations/ingestion.py`). That table serves hosts that hold credentials for
a provider's API, and nothing is authorized here.

## Configuration

This package reads no environment variable. cognee has no `SUBSTACK_*` settings and no settings
class for Substack: a publication is identified by its slug, and everything is configured on the
`substack_source(...)` call, see the argument table under Usage.

## Usage

```python
import cognee
from cognee_connector_substack import substack_source

source = substack_source(publication="my-publication")
await cognee.remember(
    source,
    dataset_name="my_substack",
    primary_key="id",
    write_disposition="merge",  # REQUIRED, the add pipeline defaults to "replace"
    max_rows_per_table=0,
    self_improvement=False,
)

# After a run, read the counts: new/changed/unchanged/deleted.
print(source.cognee_sync_stats)
```

Run the same call again whenever you want to sync. `examples/substack.py` is a runnable demo.

| Argument | Meaning | Default |
|---|---|---|
| `publication` | The Substack slug, e.g. `"my-publication"` for `https://my-publication.substack.com`. A `ValueError` unless it is a non-empty slug | required |
| `resource_name` | Names this publication: it keys the staging table, the sync state and the cleanup of deleted posts | `substack_<publication>` |
| `check_active` | Host checkpoint, called before each post is read and before each row is published | none |
| `http_client` | Pre-built `httpx` client (a test-injection point); one is built when omitted | none |
| `load_entries` | Overridable feed loader, `(publication, http_client) -> [row]` (a test-injection point) | the built-in feed fetch/parse |

All arguments are keyword-only.

**The default `resource_name` follows the publication slug.** Two sources over the same
publication share one table and one state; give each source its own pinned `resource_name` if you
want separate syncs in one dataset.

After a run, `source.cognee_sync_stats` holds counts only: `new`, `changed`, `unchanged`
(parsed but not re-ingested), `deleted` (tombstones) and `synced = new + changed`. An empty
dictionary means dlt resumed a pending load without extracting this resource: build a fresh
source and run again.

## Running on a cognee server

```python
from cognee_connector_substack.cognee_host import register

register()  # a no-op: there is nothing to register for Substack
```

Substack has no OAuth flow and no account, so cognee ships no adapter, no credential routes and
no settings for it: `register()` does nothing, `routers()` is empty, and the package declares no
`cognee.integrations` entry point. A server syncs a publication the way the SDK does, by handing
`substack_source(publication=...)` to `remember`. `CONNECTOR` (a local `ConnectorDescriptor`
served by `DescriptorConnector`) names the provider for a host's catalog (`auth: local`), derives
a connection's dataset from whatever account id a host stores for a publication
(`substack_<account id>`) and passes the publications a host names through as the sync scope's
items, with no credential; it does not enumerate publications, the source does.

## What is read

Every post in the publication's feed. A post becomes one row:

| Field | Value |
|---|---|
| id | the post's id (its link or guid) — the dlt primary key |
| url | the post's permalink |
| title | the post title |
| content | the post body, HTML stripped to text |
| pubDate | the post's publication date, ISO 8601 |
| is_partial | `true` when the post looks paywalled/truncated, see below |

The Post body is fetched from the feed's `content:encoded` (falling back to its summary), with
tags stripped and entities unescaped. Attachments, images and audio are not downloaded; only the
text is synced.

**Paywalled / subscriber-only posts.** Substack truncates `content:encoded` for posts you are
not subscribed to. Rather than silently ingesting clipped text as a full post, the connector
flags such posts with `is_partial=true` (a heuristic: body under 200 characters, or containing a
subscriber-gate phrase such as "subscribe" or "paid subscribers"). They are still ingested as
ordinary documents — the flag is a hint that the body may be incomplete.

## Incremental model

Every run parses the whole feed (a cheap GET). A post is only re-yielded when it is **new** or
its content hash **changed** since the last complete run; an unchanged post is skipped entirely,
so a quiet sync costs the feed read and no LLM calls. The latest `pubDate` is recorded as the
cursor in the sync state.

The sync state is kept in `dlt.current.resource_state()` and holds the ids of the posts the last
complete run published (`members`, sorted), each post's content hash (`by_id`) and the latest
`pubDate` (`last_pub_date`). It is written after the last row, so a run that raises keeps the
old state. It holds ids and hashes, never post text.

## Deletion

A post is forgotten when a complete feed parse no longer contains a post that an earlier run
published (it was unpublished upstream, or moved out of the feed's archive). The diff is computed
after the feed parse, so a failed fetch or parse aborts before any tombstone: a partial feed can
never look like a mass deletion.

**Gap:** a Substack feed carries the full archive of *recent* posts. If a publication's feed
truncates its backlog, older posts would age out of the feed and be forgotten as deleted. Today
Substack's feed carries the full archive; if you hit a feed that truncates, scope that
publication to a separate dataset.

## Graph shape

Posts are plain text documents. Entities with the same name merge across posts, so a person
named in two posts is one node. A post's `id`/`url`/`title`/`pubDate`/`is_partial` are kept as
document metadata; no node sets or structure are set (a feed has no hierarchy).

## Development

From a `cognee-connectors` checkout, with cognee installed (the workspace's `dev` group has it;
the integration tests run its pipeline):

```bash
export COGNEE_ENV_FILE=<an empty file> TELEMETRY_DISABLED=1 LITELLM_MODE=PRODUCTION LLM_API_KEY=sk-test-dummy
PYTHONPATH=core:connectors/substack python -m pytest connectors/substack/tests -q
python scripts/check_cognee_free.py cognee_connector_substack
```

No Substack account or network is needed: the tests inject `load_entries` and drive the walker
with pre-parsed entries and a plain dict as state. `tests/unit/test_substack_source.py` covers the
ingest path and the incremental cursor (through a real dlt pipeline on SQLite), and
`tests/unit/test_substack_connector.py` pins `CONNECTOR`.
