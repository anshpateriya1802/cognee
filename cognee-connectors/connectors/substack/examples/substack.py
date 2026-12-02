"""Substack connector demo: a feed is synced, edited and pruned, and each sync is shown.

``substack_source`` returns a ``dlt`` resource that you hand straight to ``cognee.remember``.
Each post of a publication's RSS feed becomes one document, with its URL as id. Every run
fetches the whole feed, so a re-sync extracts only the posts whose content changed, and a post
you delete or unpublish upstream leaves memory on the next sync.

This script uses the source's ``fetch`` injection point to serve a small synthetic feed, so the
demo runs fully offline and reproducibly (Substack's live feed cannot be edited to show deletion).
To sync a real publication instead, pass its feed URL and drop the ``fetch=`` argument::

    source = substack_source(feed_url="https://example.substack.com/feed")

Setup: install ``cognee-connector-substack`` next to cognee and set your LLM key
(``LLM_API_KEY``) in ``.env`` like any other cognee example. No account or token is needed.

Run it:

    python connectors/substack/examples/substack.py
"""

import asyncio

import cognee

from cognee_connector_substack import substack_source

DATASET_NAME = "substack_demo"
FEED_URL = "https://example.substack.com/feed"

# Routing kwargs for remember(). Pass the same ones on every later sync.
#   write_disposition="merge" is REQUIRED: the add pipeline defaults to "replace",
#     which would wipe the whole synced feed on the next sync.
#   max_rows_per_table=0 guarantees no per-table read cap applies, so
#     forget-on-delete compares against the *entire* synced feed.
#   incremental_loading is left at its default (True) so a re-sync only builds
#     the graph for new or changed posts instead of the whole feed again.
REMEMBER_KWARGS = {
    "primary_key": "id",
    "write_disposition": "merge",
    "max_rows_per_table": 0,
    "self_improvement": False,
}


def make_feed(posts):
    items = []
    for url, (title, body) in posts.items():
        items.append(
            "<item>"
            f"<title>{title}</title><link>{url}</link><guid>{url}</guid>"
            f"<pubDate>Wed, 01 Jan 2026 10:00:00 GMT</pubDate>"
            f"<content:encoded><![CDATA[{body}]]></content:encoded></item>"
        )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">'
        f"<channel><title>Example Substack</title>{''.join(items)}</channel></rss>"
    ).encode()


# The synthetic publication's posts: {<post url>: (<title>, <html body>)}.
# A module-level dict so the injected fetch below can serve a changing feed across runs.
CURRENT_POSTS = {
    "https://example.substack.com/p/intro": (
        "Introduction",
        "<p>We are building a memory agent.</p>",
    ),
    "https://example.substack.com/p/roadmap": (
        "Roadmap",
        "<p>This year we ship the connector ecosystem.</p>",
    ),
}

QUESTION = "What are we building this year?"


def fetch_feed(url):
    """Test-style injection: serve the current synthetic feed instead of Substack's."""
    return make_feed(CURRENT_POSTS)


async def sync_and_ask() -> None:
    source = substack_source(feed_url=FEED_URL, fetch=fetch_feed)
    await cognee.remember(source, dataset_name=DATASET_NAME, **REMEMBER_KWARGS)
    stats = source.cognee_sync_stats
    print(
        f"Sync stats: synced={stats.get('synced')} unchanged={stats.get('unchanged')} "
        f"deleted={stats.get('deleted')}"
    )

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

    # ── First sync: every post is read and extracted ──────────────────
    print("\n=== First sync ===")
    await sync_and_ask()

    # ── Edit one post, delete another, publish a new one ───────────────
    CURRENT_POSTS["https://example.substack.com/p/roadmap"] = (
        "Roadmap",
        "<p>This year we ship the connector ecosystem and the mobile app.</p>",
    )
    del CURRENT_POSTS["https://example.substack.com/p/intro"]
    CURRENT_POSTS["https://example.substack.com/p/launch"] = (
        "Launch",
        "<p>Today we launch the public beta.</p>",
    )

    # ── Second sync: only the changed and new posts are extracted again, and
    # ── the deleted post is forgotten ───────────────────────────────────
    print("\n=== Second sync ===")
    await sync_and_ask()


if __name__ == "__main__":
    asyncio.run(main())
