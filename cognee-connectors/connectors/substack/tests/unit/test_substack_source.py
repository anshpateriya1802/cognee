"""The Substack source reads a publication's RSS feed completely, and forgets a
post only on a complete, successful fetch.

Every run fetches the whole feed, one row per post with its URL as id. A post
whose content did not change is skipped; a post that disappeared from the feed
is tombstoned (deleted upstream, unpublished, or a narrowed selection). A feed
that cannot be fetched or parsed never forgets anything. The walker is driven
with a plain dict for state and an injected ``fetch``, so no network and no dlt
pipeline are needed.
"""

import hashlib

import pytest

from cognee_connector_substack import source as substack_module
from cognee_connector_substack import substack_source
from cognee_connector_substack.source import (
    SubstackFeedError,
    _iter_rows,
    _pick_id,
    _slugify,
)
from cognee_connectors_core.dlt_conventions import (
    DOCUMENT_SOURCE_ATTR,
    NODE_SET_COLUMN,
    PIPELINE_SCOPE_ATTR,
)

TABLE = "substack_test"
VERSION_GUARD = (
    "Substack sync requires a Cognee build that reads per-row node sets "
    "(DOCUMENT_SYNC_VERSION >= 3). Upgrade Cognee before syncing."
)
FEED_URL = "https://example.substack.com/feed"
PLAIN_COLUMNS = {"id", "title", "content", "url", "pubDate", "is_partial", "_deleted"}
EMPTY_STATS = {"synced": 0, "deleted": 0, "unchanged": 0}

POSTS = {
    "https://example.substack.com/p/first": {
        "title": "First post",
        "pubDate": "Tue, 01 Jan 2026 10:00:00 GMT",
        "content": "<p>Hello from the first post.</p>",
    },
    "https://example.substack.com/p/second": {
        "title": "Second post",
        "pubDate": "Wed, 02 Jan 2026 10:00:00 GMT",
        "content": "<p>Second post body.</p>",
    },
    "https://example.substack.com/p/third": {
        "title": "Third post",
        "pubDate": "Thu, 03 Jan 2026 10:00:00 GMT",
        "content": "<p>Third post body.</p>",
    },
}
ALL_IDS = list(POSTS)


def _feed(posts=None, channel_title="Example Substack"):
    posts = posts if posts is not None else POSTS
    items = []
    for url, post in posts.items():
        items.append(
            "<item>"
            f"<title>{post['title']}</title>"
            f"<link>{url}</link>"
            f"<guid>{url}</guid>"
            f"<pubDate>{post['pubDate']}</pubDate>"
            f"<content:encoded><![CDATA[{post['content']}]]></content:encoded>"
            "</item>"
        )
    body = "".join(items)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">'
        f"<channel><title>{channel_title}</title>{body}</channel></rss>"
    ).encode()


def _fetch_feed(posts=None, *, error=None):
    def fetch(url):
        if error is not None:
            raise error
        return _feed(posts)

    return fetch


def _rows(fetch, state=None, stats=None, check_active=None, url=FEED_URL):
    state = {} if state is None else state
    stats = dict(EMPTY_STATS) if stats is None else stats
    return list(_iter_rows(url, fetch, state, stats, check_active)), state, stats


# --- factory ---------------------------------------------------------------------------------


def test_the_resource_is_a_merge_resource_tagged_for_document_ingestion():
    resource = substack_source(feed_url=FEED_URL, resource_name=TABLE)

    assert resource.name == TABLE
    assert getattr(resource, DOCUMENT_SOURCE_ATTR) == "substack"
    assert getattr(resource, PIPELINE_SCOPE_ATTR) == TABLE
    hints = resource.compute_table_schema()
    assert hints["write_disposition"] == "merge"
    assert hints["columns"]["_deleted"]["hard_delete"] is True
    assert resource.cognee_sync_stats == {}


def test_an_older_core_without_structure_support_is_refused(monkeypatch):
    monkeypatch.setattr(substack_module.dlt_utils, "host_document_sync_version", lambda: 2)

    with pytest.raises(RuntimeError) as refused:
        substack_source(feed_url=FEED_URL)

    assert str(refused.value) == VERSION_GUARD


def test_bad_feed_url_and_publication_are_refused():
    for kwargs in ({"feed_url": ""}, {"feed_url": "  "}, {"publication": ""}):
        with pytest.raises(ValueError, match="feed_url|publication"):
            substack_source(**kwargs)

    with pytest.raises(ValueError, match="publication"):
        substack_source(publication="bad/slug")

    with pytest.raises(ValueError, match="feed_url or publication"):
        substack_source()


def test_publication_builds_the_feed_url():
    # Building a source only validates and names the resource; the feed URL is
    # captured in the resource's closure, so the default name matches the URL
    # that publication would expand to.
    expected = "substack_" + hashlib.sha256(b"https://example.substack.com/feed").hexdigest()[:12]
    assert substack_source(publication="example").name == expected
    assert substack_source(publication="example", resource_name=TABLE).name == TABLE


def test_the_default_name_follows_the_feed_url():
    expected = "substack_" + hashlib.sha256(FEED_URL.encode()).hexdigest()[:12]
    assert substack_source(feed_url=FEED_URL).name == expected
    assert substack_source(feed_url=FEED_URL, resource_name=TABLE).name == TABLE


def test_a_bad_resource_name_is_refused():
    with pytest.raises(ValueError, match="resource_name"):
        substack_source(feed_url=FEED_URL, resource_name="")


# --- feed parsing and helpers -----------------------------------------------------------------


def test_pick_id_prefers_an_absolute_guid():
    assert _pick_id("https://x.substack.com/p/1", "https://y") == "https://x.substack.com/p/1"
    assert _pick_id("a-short-guid", "https://y") == "https://y"
    assert _pick_id("", "") == ""


def test_slugify_normalizes():
    assert _slugify("MyBlog") == "myblog"
    assert _slugify("my-blog") == "my_blog"
    assert _slugify("...") == "publication"


# --- walk ------------------------------------------------------------------------------------


def test_the_walk_yields_one_row_per_post_and_writes_state_after(monkeypatch):
    state, stats = {}, dict(EMPTY_STATS)
    rows = _iter_rows(FEED_URL, _fetch_feed(), state, stats)

    row = next(rows)
    assert state == {}, "state must not advance while rows are still being yielded"

    all_rows = [row, *rows]
    assert {r["id"] for r in all_rows} == set(ALL_IDS)
    assert all(not r["_deleted"] for r in all_rows)
    assert state["posts"]  # the full snapshot
    assert stats == {**EMPTY_STATS, "synced": 3}


def test_rows_carry_the_document_columns_and_node_set():
    (rows, _state, _stats) = _rows(_fetch_feed())
    first = next(r for r in rows if r["id"] == ALL_IDS[0])

    assert set(first) == PLAIN_COLUMNS | {NODE_SET_COLUMN}
    assert first[NODE_SET_COLUMN] == ["substack:example"]
    assert first["url"] == ALL_IDS[0]
    assert first["title"] == "First post"
    assert first["is_partial"] is False
    assert "Hello from the first post." in first["content"]


def test_incremental_run_skips_unchanged_posts():
    (_, prev_state, _) = _rows(_fetch_feed())

    (rows, state2, stats) = _rows(_fetch_feed(), state=prev_state)

    assert rows == []
    assert stats == {**EMPTY_STATS, "unchanged": 3}
    assert state2 == prev_state


def test_a_changed_post_is_re_emitted_unchanged_ones_skipped():
    (_, state, _) = _rows(_fetch_feed())
    changed = dict(POSTS)
    changed[ALL_IDS[1]] = {
        **changed[ALL_IDS[1]],
        "content": "<p>Second post body, edited.</p>",
    }

    (rows, _, stats) = _rows(_fetch_feed(changed), state=state)

    assert [r["id"] for r in rows] == [ALL_IDS[1]]
    assert "edited" in rows[0]["content"]
    assert stats == {**EMPTY_STATS, "synced": 1, "unchanged": 2}


def test_a_post_gone_from_the_feed_is_tombstoned_once():
    state = {"posts": {i: {"pubDate": POSTS[i]["pubDate"], "hash": "x"} for i in ALL_IDS}}
    remaining = {k: v for k, v in POSTS.items() if k != ALL_IDS[2]}

    (rows, state2, stats) = _rows(_fetch_feed(remaining), state=state)

    assert rows[-1] == {"id": ALL_IDS[2], "_deleted": True}
    assert [r["id"] for r in rows if not r["_deleted"]] == ALL_IDS[:2]
    assert stats == {**EMPTY_STATS, "synced": 2, "deleted": 1}
    assert ALL_IDS[2] not in state2["posts"]

    (rows, _, _) = _rows(_fetch_feed(remaining), state=state2)
    assert [r for r in rows if r["_deleted"]] == []


def test_an_empty_feed_forgets_every_post_on_the_next_run():
    state = {"posts": {i: {"pubDate": POSTS[i]["pubDate"], "hash": "x"} for i in ALL_IDS}}

    (rows, state2, stats) = _rows(_fetch_feed({}), state=state)

    assert [r["id"] for r in rows if r["_deleted"]] == ALL_IDS
    assert state2["posts"] == {}
    assert stats == {**EMPTY_STATS, "deleted": 3}


def test_an_empty_feed_with_no_history_syncs_nothing_and_tombstones_nothing():
    (rows, state, stats) = _rows(_fetch_feed({}))

    assert rows == []
    assert state["posts"] == {}
    assert stats == EMPTY_STATS


def test_a_transient_fetch_error_aborts_and_forgets_nothing():
    state = {"posts": {i: {"pubDate": POSTS[i]["pubDate"], "hash": "x"} for i in ALL_IDS}}

    with pytest.raises(SubstackFeedError, match="Could not fetch"):
        _rows(_fetch_feed(error=TimeoutError("boom")), state=state)

    assert state["posts"], "no tombstone on a transient error"


def test_a_malformed_feed_raises_and_forgets_nothing():
    state = {"posts": {i: {"pubDate": POSTS[i]["pubDate"], "hash": "x"} for i in ALL_IDS}}

    def bad_feed(url):
        return b"<rss><channel><item>"

    with pytest.raises(SubstackFeedError, match="not valid XML"):
        _rows(bad_feed, state=state)

    assert state["posts"]


def test_a_paywalled_post_is_flagged_partial():
    posts = {
        "https://example.substack.com/p/gated": {
            "title": "For subscribers",
            "pubDate": "Fri, 04 Jan 2026 10:00:00 GMT",
            "content": (
                "<p>The full post is behind the paywall. This post is for paid subscribers.</p>"
            ),
        }
    }

    (rows, _, _) = _rows(_fetch_feed(posts))
    (row,) = rows

    assert row["is_partial"] is True


def test_check_active_runs_before_each_post_and_its_error_leaves_state_alone():
    calls = []

    def revoked():
        calls.append(1)
        if len(calls) == 2:
            raise PermissionError("access revoked")

    state = {}
    with pytest.raises(PermissionError, match="access revoked"):
        list(_iter_rows(FEED_URL, _fetch_feed(), state, dict(EMPTY_STATS), revoked))

    assert len(calls) == 2
    assert state == {}
