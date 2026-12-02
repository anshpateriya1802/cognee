# cognee-connector-substack

A Substack data-source connector for [cognee](https://github.com/topoteretes/cognee): sync a
publication's newsletter posts into memory, incrementally, with forget-on-delete.

It exposes a `dlt` source you hand to `cognee.remember(...)`, reusing cognee's existing DLT
ingestion path. Every post becomes one text document that goes through normal chunking and LLM
graph extraction.

The package also carries the provider's connection contract (`CONNECTOR`, a local descriptor on
`cognee-connectors-core`), so a host's catalog can name the provider.

## Install

```bash
pip install cognee-connector-substack             # the connector and its DLT source
pip install "cognee-connector-substack[cognee]"   # plus cognee itself, which runs the sync
```

## Requirements

cognee 1.6.5 or later whose ingestion reads per-row node sets (`DOCUMENT_SYNC_VERSION` 2,
cognee 1.6.6rc1 or later; the source refuses an older one when it is built, before it reads
anything). There is no account, no token and no setup: the connector reads a publication's
public RSS feed. It fetches and parses that feed with the Python standard library, so the
package declares no third-party runtime dependency beyond `cognee-connectors-core[dlt]`.

**SDK only.** The connector has no entry in cognee's integration provider table
(`cognee/modules/integrations/ingestion.py`). That table serves hosts that hold credentials for
a provider's API, and a public feed needs no credential; a server syncs a publication the way
the SDK does.

## Configuration

This package reads no environment variable. cognee has no `SUBSTACK_*` settings and no settings
class for Substack: a feed needs no credential, and everything is configured on the
`substack_source(...)` call, see the argument table under Usage.

## Usage

```python
import cognee
from cognee_connector_substack import substack_source

source = substack_source(publication="example")
await cognee.remember(
    source,
    dataset_name="my_newsletter",
    primary_key="id",
    write_disposition="merge",  # REQUIRED, the add pipeline defaults to "replace"
    max_rows_per_table=0,
    self_improvement=False,
)

# A normal return can still have skipped posts: read the counts.
assert source.cognee_sync_stats["deleted"] == 0
```

Run the same call again whenever you want to sync. `examples/substack.py` is a runnable demo
that reads a canned feed (no network), syncs it, edits and removes posts and syncs again.

| Argument | Meaning | Default |
|---|---|---|
| `publication` | The publication's Substack slug or URL: `"example"`, `"https://example.substack.com"`, or a full feed URL (`.../feed`) | required |
| `resource_name` | Names this publication: it keys the staging table, the sync state and the cleanup of deleted posts | `substack_<publication slug>` |
| `fetch` | Callable `fetch(url) -> bytes` replacing the default standard-library fetch (tests/hosts) | default fetch |
| `check_active` | Host checkpoint, called before each post row is published | none |

All arguments are keyword-only.

`publication` must be a slug (`"example"`), a Substack host (`"example.substack.com"`), or a
Substack (that `https://example.substack.com` or `https://example.substack.com/feed`). A bare,
non-Substack URL, an empty value or a malformed slug is a `ValueError` when the source is built.

**The default `resource_name` follows the publication slug.** Two sources over the same
publication share one table and one state; two publications in one dataset need different names
(the default already differs). Pass a pinned `resource_name` when you want to split one
publication across datasets.

After a run, `source.cognee_sync_stats` holds counts: `synced` (posts read and published) and
`deleted` (tombstones). An empty dictionary means dlt resumed a pending load without extracting
this resource: build a fresh source and run again.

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
a connection's dataset from whatever slug a host stores for a publication
(`substack_<publication>`) and passes the publications a host names through as the sync scope's
items, with no credential; it does not read a feed, the source does.

## What is read

Every post in the publication's feed becomes one row:

| Field | Value |
|---|---|
| id | `substack:<guid>` (the post's feed guid, its link when there is no guid) — the dlt primary key |
| title | the post title, or `Untitled post` |
| content | the post body (`content:encoded`, else the feed summary) with HTML stripped to text |
| url | the post's link |
| pubDate | the post's publication time as an RFC 3339 string (when the feed gives one) |
| cognee_node_set | `substack:<publication>` |
| _deleted | `false` for a post, `true` for a tombstone |

Posts are ordered by publication time ascending, then by id, so the same feed gives the same rows
byte for byte.

## Incremental model

There is no cursor. Every run reads the whole feed and publishes a row for each post it contains.
A post whose text did not change makes the same row, cognee recognises it by its content hash, and
nothing is extracted again, so a quiet sync costs the feed read and no LLM calls. `pubDate` is
carried on each row for reference but is not used as a cursor, because a post can be edited after
publication and a publication can move posts between feed pages.

The sync state is kept in `dlt.current.resource_state()` and holds the ids of the posts the last
complete run published (`members`, sorted) and a format version (`v`). It is written after the
last row, so a run that raises keeps the old state. It holds post ids and no post text.

## Deletion and its gaps

A post is forgotten when a complete feed read no longer contains a post that an earlier run
published. That covers the real Substack shape: an unpublished post simply disappears from the
feed, so it is forgotten on the next sync. A post that fell out of the feed for any other reason
is forgotten the same way:

- The feed URL is fixed when the source is built, so a typo in `publication` that selects a
  different feed forgets the first publication's rows on the next sync. Validate the slug before
  you pin a `resource_name`.
- A feed that becomes invalid or unreachable raises `SubstackFeedUnavailableError` (or
  `SubstackFeedFormatError` for a document that parses as XML but is not a feed) before anything
  is published or forgotten.
- A valid feed with no posts is a complete, empty listing and forgets every post it synced.

Gaps:

- **Paywalled posts.** Substack's feed may deliver a truncated or gated version of a
  subscriber-only post (`content:encoded` is clipped there). This connector ingests exactly what
  the feed provides and does not guess whether a post is gated, so a truncated post is stored as
  truncated. If you need the full text of gated posts, use the publication's API from your own
  account.
- Substack's feed is paginated; a publication with many posts may not list its entire archive in
  one feed. Posts older than the feed's window are treated as gone (the same as deleted).
- A post that is edited while a run reads it is stored as read, and the next run replaces it.
- Only one active sync per publication and dataset is supported.
- `cognee.forget(data_id=...)` of a post that is still in the feed is undone by the next sync
  (see Privacy).

## Privacy

This connector reads published newsletter posts. Nothing is fetched until you construct a source
and call `remember`.

**Where it goes**

- The post text becomes cognee documents. During cognify it is sent to your configured LLM and
  embedding providers, like any document you add to cognee. Check that you may send the posts
  there, or use local models. Anyone with read access to the target dataset can read them, so
  keep a publication in its own dataset.
- dlt state stores the post ids, which come from the feed. dlt's staging database for the dataset
  (`dlt_database_<dataset>`) holds the text of every post.
- Logs, errors and `cognee_sync_stats` carry counts and the feed URL, never post text.

**What forget removes and what it does not**

- `cognee.forget(data_id=...)` or `forget(dataset=...)` removes the documents, graph and vectors,
  but **not** the staged copy of the text or the dlt state, so the next sync under the same
  dataset and `resource_name` builds everything again. Permanent erasure today means removing the
  post from the feed (unpublishing it) and syncing.
- dlt also keeps completed load packages, with the text of every row, under `~/.dlt` of the
  process, outside cognee's data directories. A post that was removed from the feed leaves the
  graph but not that copy. This is a core gap, not specific to Substack.

## Graph shape

Posts are plain text documents. Entities with the same name merge across posts, so a person named
in two posts is one node. The node set `substack:<publication>` lets
`recall(..., node_name=["substack:example"])` scope a search to one publication (or to Substack
as a whole with `node_name=["substack"]` prefixes documented by cognee).

## Development

From a `cognee-connectors` checkout, with cognee installed (the workspace's `dev` group has it;
the integration tests run its pipeline):

```bash
export COGNEE_ENV_FILE=<an empty file> TELEMETRY_DISABLED=1 LITELLM_MODE=PRODUCTION LLM_API_KEY=sk-test-dummy
PYTHONPATH=core:connectors/substack python -m pytest connectors/substack/tests -q
python scripts/check_cognee_free.py cognee_connector_substack
```

No Substack account is needed: the tests hang a canned feed off an injected `fetch` (no network).
`tests/unit/test_substack_source.py` drives the parser and the walk with a dict as state and the
resource through a real dlt pipeline on SQLite, and `tests/unit/test_substack_connector.py` pins
`CONNECTOR`. The integration tests run the real cognee pipeline and stop at the Data records.
