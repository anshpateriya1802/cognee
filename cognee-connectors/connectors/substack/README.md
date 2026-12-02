# cognee-connector-substack

A Substack data-source connector for [cognee](https://github.com/topoteretes/cognee): sync a
publication's public RSS feed into memory, incrementally, with forget-on-delete.

It exposes a `dlt` source you hand to `cognee.remember(...)`, reusing cognee's existing DLT
ingestion path. Every post becomes one text document that goes through normal chunking and LLM
graph extraction.

Substack has no delete feed: an unpublished post just disappears from the RSS feed. So this
connector is a **full-snapshot** sync, the same shape as the Obsidian and Notion connectors.
Every run fetches the whole feed again, emits a row per post that is new or changed since the
last run, and tombstones posts that are no longer in the feed — forget-on-delete for free
through cognee's existing `orphan_cleanup`.

## Install

```bash
pip install cognee-connector-substack             # the connector and its DLT source
pip install "cognee-connector-substack[cognee]"   # plus cognee itself, which runs the sync
```

## Requirements

cognee 1.6.5 or later whose ingestion reads per-row node sets (`DOCUMENT_SYNC_VERSION` 3,
cognee 1.6.6rc1 or later; the source refuses an older one when it is built, before it fetches
anything). No account, no token, no OAuth: the connector reads the publication's public feed
over HTTPS with the standard library. The feed is parsed as RSS 2.0 with `xml.etree`, no third
party feed library is used.

## Configuration

This package reads no environment variable. cognee has no `SUBSTACK_*` settings and no settings
class for Substack: everything is configured on the `substack_source(...)` call, see the
argument table under Usage.

## Usage

```python
import cognee
from cognee_connector_substack import substack_source

source = substack_source(feed_url="https://example.substack.com/feed")
await cognee.remember(
    source,
    dataset_name="my_publication",
    primary_key="id",
    write_disposition="merge",  # REQUIRED, the add pipeline defaults to "replace"
    max_rows_per_table=0,
    self_improvement=False,
)
```

Run the same call again whenever you want to sync. `examples/substack.py` is a runnable demo
that syncs a feed and shows an `, a deletion and a re-sync.

| Argument | Meaning | Default |
|---|---|---|
| `feed_url` | The publication's RSS feed URL, e.g. `https://example.substack.com/feed` | one of `feed_url`/`publication` is required |
| `publication` | A Substack slug (`example` for `example.substack.com`); the feed URL is built from it | none |
| `resource_name` | Names the staging table, the sync state and the cleanup of deleted posts | `substack_<12 hex of the sha256 of the feed URL>` |
| `fetch` | Test injection point; a callable `fetch(feed_url) -> bytes`. When omitted the feed is fetched over HTTPS | none |
| `check_active` | Host checkpoint, called before each post is processed and before each row is published | none |

All arguments are keyword-only.

**The default `resource_name` follows the feed URL.** Changing the feed (a different
publication, or a custom domain) changes it, and the next sync then ingests every post again
under the new name, while the documents synced under the old name stay until you forget them.
Pass a `resource_name` to pin it. Two feeds in one dataset need different names (the default
already differs).

After a run, `source.cognee_sync_stats` holds counts only: `synced` (posts published),
`unchanged` (present but skipped) and `deleted` (tombstones). An empty dictionary means dlt
resumed a pending load without extracting this resource: build a fresh source and run again.

## What is synced

The whole RSS feed of the publication, one document per post:

| Field | Value |
|---|---|
| id | the post's URL (the feed's `guid` when it is an absolute URL, else `link`) — the dlt primary key |
| title | the post's `title` |
| content | the post's `content:encoded` (or `description`) HTML converted to readable text |
| url | the post's `link` |
| pubDate | the feed's `pubDate` for the post (the incremental cursor) |
| is_partial | `True` for a paywalled/subscriber-only post whose feed content is truncated (see below) |
| cognee_node_set | `["substack:<publication>"]`, where `<publication>` is derived from the feed's host |

Post content is converted to text with a small HTML-to-text renderer (headings, lists, quotes,
links, inline code are preserved as light Markdown). The rendered text is stored; attachments
(images) are not downloaded.

**Paywalled / subscriber-only posts.** Substack truncates `content:encoded` for posts that are
for paid subscribers — the feed keeps only a teaser. Rather than silently ingesting clipped text
as if it were whole, the connector flags such posts with `is_partial=True` (detected from the
post's own teaser wording). The teaser is still ingested; the flag makes the partial nature
visible to a search UI.

## Incremental model

There is no network-side cursor; the feed is the snapshot. Every run fetches the whole feed,
parses it, and publishes a row for each post whose content (its `pubDate` and body hash) changed
since the last run. A post whose content did not change makes the same row, cognee recognises it
by its content hash, and nothing is extracted again — so a quiet sync costs one fetch and no
LLM calls.

The sync state is kept in `dlt.current.resource_state()` and holds the ids of the posts the last
complete run published (`posts`), keyed by a content fingerprint. It is written after the last
row, so a run that raises keeps the old state. It holds ids and fingerprints, not post text.

## Deletion

A post is forgotten when a complete, successful fetch no longer contains a post that an earlier
run published. This is the desired forget-on-delete: deleting or unpublishing a post upstream
removes it from the graph on the next sync.

The feed is fetched and parsed **before** the first row is published. If anything fails, nothing
is forgotten:

- If the feed cannot be fetched (network error, non-200, timeout), the run raises
  `SubstackFeedError` before it reads anything or touches the state.
- If the feed is not valid XML, the run raises `SubstackFeedError` the same way.
- A post whose row cannot be built never aborts the run; malformed HTML in one post degrades to
  a tag-strip rather than dropping the post.

Gaps:

- **A feed that is genuinely empty forgets every post.** A publication with no posts (or a feed
  that has gone empty) is a valid empty snapshot, so every post it published before is forgotten.
  If that is not what you want, an empty feed is indistinguishable from a feed that lost its
  posts — this connector treats an empty feed as a complete listing.
- Only one active sync per feed and dataset is supported.
- `cognee.forget(data_id=...)` of a post that is still in the feed is undone by the next sync
  (the staged copy of the text is kept by dlt, so the next sync builds it again).

## Privacy

This connector fetches a public feed. Nothing is fetched until you construct a source and call
`remember`. The post text becomes cognee documents, and during cognify it is sent to your
configured LLM and embedding providers, like any document you add to cognee. Keep a publication
in its own dataset so it is easy to inspect and forget.

## Graph shape

Posts are plain text documents with a node set (`substack:<publication>`). Entities with the
same name merge across posts, so a person named in two posts is one node. A post's `cognee_node_set`
scopes it; `recall(..., node_name=["substack:example"])` searches only that publication.

## Running on a cognee server

Substack has no OAuth flow and no account, so cognee ships no adapter, no credential routes and
no settings for it; the package declares no `cognee.integrations` entry point. A server syncs a
feed the way the SDK does, by handing `substack_source(feed_url=...)` to `remember`. `CONNECTOR`
(a local `ConnectorDescriptor` served by `DescriptorConnector`) names the provider for a host's
catalog (`auth: local`), derives a connection's dataset from whatever account id a host stores
for a publication (`substack_<account id>`) and passes the feed URLs a host names through as the
sync scope's items, with no credential.

## Development

From a `cognee-connectors` checkout, with cognee installed (the workspace's `dev` group has it;
the integration tests run its pipeline):

```bash
PYTHONPATH=core:connectors/substack python -m pytest connectors/substack/tests/unit -q
python scripts/check_cognee_free.py cognee_connector_substack
```

`tests/unit/test_substack_source.py` drives the walk with a dict as state and an injected fake
feed (no network), and `tests/unit/test_substack_connector.py` pins `CONNECTOR`.
