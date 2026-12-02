"""Substack connector demo: a new post is ingested, an edited post replaces its old version, a deleted post is forgotten.

``substack_source`` returns a ``dlt`` resource that you hand straight to ``cognee.remember``.
Each post of a publication's feed becomes one document, with its feed guid as id. Every run reads
the whole feed, so a re-sync extracts only the posts whose text changed, and a post that
disappears from the feed leaves memory on the next sync.

This script serves a canned feed through the source's ``fetch`` hook, so it works with no network
and no Substack account. To sync a real publication, drop the ``fetch=`` argument and pass your
slug: ``substack_source(publication="example")``. Warning: this script first wipes the whole
cognee instance it runs against (``prune_data()`` and ``prune_system(metadata=True)``), not just
this dataset, so run it against a throwaway instance (a scratch ``SYSTEM_ROOT_DIRECTORY`` and
``DATA_ROOT_DIRECTORY``) and remove those two calls before pointing it at memory you want to keep.

Privacy / opt-in
----------------
The text of every post goes to your configured LLM and embedding providers. Nothing is fetched
until you build a source and run it. Keep a publication in its own dataset so it is easy to
inspect and forget (``cognee.forget`` does not remove the staged copy of the text, so the next
sync builds the posts again).

Setup: install ``cognee-connector-substack`` next to cognee and set your LLM key
(``LLM_API_KEY``) in ``.env`` like any other cognee example. No account or token is needed.

Run it:

    python connectors/substack/examples/substack.py
"""

import asyncio

import cognee

from cognee_connector_substack import substack_source

# Keep the publication in its own dataset so it is easy to inspect and forget.
DATASET_NAME = "substack_newsletter"

# Routing kwargs for remember(). Pass the same ones on every later sync.
#   write_disposition="merge" is REQUIRED: the add pipeline defaults to "replace",
#     which would wipe the whole synced publication on the next sync.
#   max_rows_per_table=0 guarantees no per-table read cap applies (even if
#     DLT_MAX_ROWS_PER_TABLE is set), so forget-on-delete compares against the
#     *entire* synced feed.
#   incremental_loading is left at its default (True) so a re-sync only builds
#     the graph for new or changed posts instead of the whole feed again.
SUBSTACK_REMEMBER_KWARGS = {
    "primary_key": "id",
    "write_disposition": "merge",
    "max_rows_per_table": 0,
    "self_improvement": False,
}

# A canned feed, so the demo is deterministic and needs no network. A real run
# passes `publication="example"` and drops `fetch=`.
FEED = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">
  <channel>
    <title>Example Newsletter</title>
    <link>https://example.substack.com</link>
    <item>
      <guid>post-1</guid>
      <title>Introducing the routing engine</title>
      <link>https://example.substack.com/p/routing-engine</link>
      <pubDate>Mon, 01 Jun 2026 09:00:00 +0000</pubDate>
      <content:encoded><![CDATA[<p>Ada leads the routing engine.</p>]]></content:encoded>
    </item>
    <item>
      <guid>post-2</guid>
      <title>The compiler paper</title>
      <link>https://example.substack.com/p/compiler-paper</link>
      <pubDate>Tue, 02 Jun 2026 09:00:00 +0000</pubDate>
      <content:encoded><![CDATA[<p>Grace wrote the compiler paper.</p>]]></content:encoded>
    </item>
    <item>
      <guid>post-3</guid>
      <title>Weekly notes</title>
      <link>https://example.substack.com/p/weekly-notes</link>
      <pubDate>Wed, 03 Jun 2026 09:00:00 +0000</pubDate>
      <content:encoded><![CDATA[<p>Project Atlas ships this month.</p>]]></content:encoded>
    </item>
  </channel>
</rss>
"""

QUESTION = "Who leads the routing engine?"


def fetch_feed(url: str) -> bytes:
    """Serve the canned feed for the demo (the source only calls this for its own URL)."""
    return FEED.encode("utf-8")


async def sync_and_ask() -> None:
    source = substack_source(publication="example", fetch=fetch_feed)
    await cognee.remember(source, dataset_name=DATASET_NAME, **SUBSTACK_REMEMBER_KWARGS)
    print("Sync stats:", source.cognee_sync_stats)

    answer = await cognee.recall(
        query_text=QUESTION,
        query_type=cognee.SearchType.GRAPH_COMPLETION,
        datasets=[DATASET_NAME],
    )
    print(answer[0].text)


async def main():
    # Start from a clean slate so the demo is reproducible. WARNING: this wipes the whole
    # cognee instance, every dataset, so use a throwaway instance.
    await cognee.prune.prune_data()
    await cognee.prune.prune_system(metadata=True)

    # ── First sync: every post is read and extracted ──────────────────────
    print("\n=== First sync ===")
    await sync_and_ask()

    # ── Change the feed: edit one post, delete another ──────────────────
    # This is what Substack's feed does when you edit or unpublish a post.
    FEED = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">
  <channel>
    <title>Example Newsletter</title>
    <link>https://example.substack.com</link>
    <item>
      <guid>post-1</guid>
      <title>Introducing the routing engine</title>
      <link>https://example.substack.com/p/routing-engine</link>
      <pubDate>Mon, 01 Jun 2026 09:00:00 +0000</pubDate>
      <content:encoded><![CDATA[<p>Ben leads the routing engine now.</p>]]></content:encoded>
    </item>
    <item>
      <guid>post-3</guid>
      <title>Weekly notes</title>
      <link>https://example.substack.com/p/weekly-notes</link>
      <pubDate>Wed, 03 Jun 2026 09:00:00 +0000</pubDate>
      <content:encoded><![CDATA[<p>Project Atlas ships this month.</p>]]></content:encoded>
    </item>
  </channel>
</rss>
"""

    def fetch_feed_changed(url: str) -> bytes:
        return FEED.encode("utf-8")

    # ── Second sync: only the changed posts are extracted again ───────────
    # The edited post replaces its old document and the deleted post is
    # forgotten, so the old answer does not come back.
    print("\n=== Second sync ===")
    source = substack_source(publication="example", fetch=fetch_feed_changed)
    await cognee.remember(source, dataset_name=DATASET_NAME, **SUBSTACK_REMEMBER_KWARGS)
    print("Sync stats:", source.cognee_sync_stats)


if __name__ == "__main__":
    asyncio.run(main())
