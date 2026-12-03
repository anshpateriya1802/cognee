"""Substack connector demo: sync a publication's RSS feed, then ask it a question.

``substack_source`` returns a ``dlt`` resource that you hand straight to
``cognee.remember``. Each post of a publication's public RSS feed becomes one document,
with the post's id as id. Every run parses the whole feed; only new or edited posts are
re-ingested, and a post deleted upstream is forgotten on the next sync.

Warning: this script first wipes the whole cognee instance it runs against (``prune_data()``
and ``prune_system(metadata=True)``), not just this dataset, so run it against a throwaway
instance (a scratch ``SYSTEM_ROOT_DIRECTORY`` and ``DATA_ROOT_DIRECTORY``) and remove those two
calls before pointing it at memory you want to keep.

Privacy / opt-in
----------------
The text of every post goes to your configured LLM and embedding providers. Nothing is read
until you build a source and run it. Keep a publication in its own dataset so it is easy to
inspect and forget.

Setup: install ``cognee-connector-substack`` next to cognee and set your LLM key
(``LLM_API_KEY``) in ``.env`` like any other cognee example. No account or token is needed.

Run it:

    python connectors/substack/examples/substack.py
"""

import asyncio

import cognee

from cognee_connector_substack import substack_source

# Keep the publication in its own dataset so it is easy to inspect and forget.
DATASET_NAME = "my_substack"
PUBLICATION = "example"  # -> https://example.substack.com/feed

# Routing kwargs for remember(). Pass the same ones on every later sync.
#   write_disposition="merge" is REQUIRED: the add pipeline defaults to "replace",
#     which would wipe the whole synced publication on the next sync.
#   max_rows_per_table=0 guarantees no per-table read cap applies (even if
#     DLT_MAX_ROWS_PER_TABLE is set), so forget-on-delete compares against the
#     *entire* synced feed.
SUBSTACK_REMEMBER_KWARGS = {
    "primary_key": "id",
    "write_disposition": "merge",
    "max_rows_per_table": 0,
    "self_improvement": False,
}

QUESTION = "What is this publication about?"


async def sync_and_ask() -> None:
    source = substack_source(publication=PUBLICATION)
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

    print("\n=== First sync ===")
    await sync_and_ask()

    # Run the demo again later to pick up new posts (incremental) and forget any that were
    # unpublished upstream (forget-on-delete). Only new/edited posts are re-ingested.
    print("\n=== Second sync ===")
    await sync_and_ask()


if __name__ == "__main__":
    asyncio.run(main())
