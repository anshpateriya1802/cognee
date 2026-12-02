"""The Substack source reads a feed completely, and forgets a post only on a complete listing.

The parser reads a feed document (RSS or Atom) into post records; the walk turns those into
rows and tombstones a previous member the feed no longer contains. Both are pure of dlt and are
driven with a plain dict for state; the resource is exercised through a real dlt pipeline on
SQLite.
"""

import pytest

from cognee_connector_substack import substack_source
from cognee_connector_substack import source as substack_module
from cognee_connector_substack.source import (
    SubstackFeedFormatError,
    SubstackFeedUnavailableError,
    _feed_url,
    _iter_rows,
    parse_feed,
)
from cognee_connectors_core.dlt_conventions import (
    DOCUMENT_COLUMN_HINTS,
    DOCUMENT_SOURCE_ATTR,
    NODE_SET_COLUMN,
    PIPELINE_SCOPE_ATTR,
)

TABLE = "substack_test"
# The wording Apollo gives the same guard: the columns are what the core version is needed for.
VERSION_GUARD = (
    "Substack sync requires a Cognee build that reads per-row node sets "
    "(DOCUMENT_SYNC_VERSION >= 2). Upgrade Cognee before syncing."
)
EMPTY_STATS = {"synced": 0, "deleted": 0}


def _feed(items: list[str], *, empty: bool = False) -> bytes:
    """An RSS 2.0 document whose items are supplied as raw XML strings."""
    body = "".join(items)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">\n'
        "  <channel>\n"
        '    <title>Example</title>\n'
        '    <link>https://example.substack.com</link>\n'
        f"{body}"
        "  </channel>\n"
        "</rss>\n"
    ).encode("utf-8")


def _item(guid: str, title: str, date: str, body: str = "text") -> str:
    return (
        "    <item>\n"
        f"      <guid>{guid}</guid>\n"
        f"      <title>{title}</title>\n"
        f"      <link>https://example.substack.com/p/{guid}</link>\n"
        f"      <pubDate>{date}</pubDate>\n"
        f'      <content:encoded><![CDATA[<p>{body}</p>]]></content:encoded>\n'
        "    </item>\n"
    )


# Three posts, in the order the feed lists them (not chronological).
FEED = _feed(
    [
        _item("c", "Third", "Wed, 03 Jun 2026 09:00:00 +0000", "Post C"),
        _item("a", "First", "Mon, 01 Jun 2026 09:00:00 +0000", "Post A"),
        _item("b", "Second", "Tue, 02 Jun 2026 09:00:00 +0000", "Post B"),
    ]
)
ALL_IDS = ["substack:a", "substack:b", "substack:c"]
NODE_SET = ["substack:example"]


def _posts(data: bytes = FEED) -> list[dict]:
    return parse_feed(data, "example")


# --- factory ---------------------------------------------------------------------------------


def test_the_resource_is_a_merge_resource_tagged_for_document_ingestion():
    resource = substack_source(publication="example", fetch=lambda url: FEED)

    assert resource.name == "substack_example"
    assert getattr(resource, DOCUMENT_SOURCE_ATTR) == "substack"
    assert getattr(resource, PIPELINE_SCOPE_ATTR) == "substack_example"
    hints = resource.compute_table_schema()
    assert hints["write_disposition"] == "merge"
    assert hints["columns"]["_deleted"]["hard_delete"] is True
    assert resource.cognee_sync_stats == {}


def test_a_pinned_resource_name_is_used(tmp_path):
    resource = substack_source(publication="example", resource_name=TABLE, fetch=lambda url: FEED)

    assert resource.name == TABLE
    assert getattr(resource, PIPELINE_SCOPE_ATTR) == TABLE


def test_an_older_core_without_node_set_support_is_refused(monkeypatch):
    monkeypatch.setattr(substack_module.dlt_utils, "host_document_sync_version", lambda: 1)

    with pytest.raises(RuntimeError) as refused:
        substack_source(publication="example")

    assert str(refused.value) == VERSION_GUARD


@pytest.mark.parametrize("publication", ["", "   ", 3, "https://not-substack.com", "a/b"])
def test_a_bad_publication_is_refused(publication):
    with pytest.raises(ValueError):
        substack_source(publication=publication)


@pytest.mark.parametrize("name", ["", "  ", 3])
def test_a_bad_resource_name_is_refused(name):
    with pytest.raises(ValueError, match="resource_name must be a non-empty string"):
        substack_source(publication="example", resource_name=name)


def test_feed_url_normalization():
    assert _feed_url("example") == "https://example.substack.com/feed"
    assert _feed_url("example.substack.com") == "https://example.substack.com/feed"
    assert _feed_url("https://example.substack.com") == "https://example.substack.com/feed"
    assert _feed_url("https://example.substack.com/feed") == "https://example.substack.com/feed"
    with pytest.raises(ValueError):
        _feed_url("https://not-substack.com/feed")
    with pytest.raises(ValueError):
        _feed_url("example.substack.com/feed")


# --- parse -----------------------------------------------------------------------------------


def test_parse_reads_posts_sorts_them_and_strips_html():
    posts = _posts()

    assert [post["id"] for post in posts] == ALL_IDS
    assert posts[1]["title"] == "Second"
    assert posts[1]["content"] == "Post B"
    assert posts[1]["url"] == "https://example.substack.com/p/b"
    assert posts[1]["pub_date"] == "2026-06-02T09:00:00+00:00"


def test_parse_uses_guid_and_falls_back_to_link_for_the_id():
    items = [
        '    <item>\n      <title>T</title>\n'
        '      <link>https://example.substack.com/p/no-guid</link>\n'
        '      <pubDate>Mon, 01 Jun 2026 09:00:00 +0000</pubDate>\n'
        "    </item>\n"
    ]
    (post,) = _posts(_feed(items))

    assert post["id"] == "substack:https://example.substack.com/p/no-guid"


def test_parse_skips_an_item_with_no_guid_and_no_link():
    items = [
        '    <item>\n      <title>T</title>\n      <pubDate>Mon, 01 Jun 2026 09:00:00 +0000</pubDate>\n'
        "    </item>\n"
    ]
    assert _posts(_feed(items)) == []


def test_parse_of_an_empty_but_valid_feed_is_empty():
    assert _posts(_feed([], empty=True)) == []


def test_parse_refuses_a_non_feed_xml_document():
    data = b"<?xml version='1.0'?><html><body>not a feed</body></html>"

    with pytest.raises(SubstackFeedFormatError):
        parse_feed(data, "example")


def test_parse_refuses_invalid_xml():
    with pytest.raises(SubstackFeedUnavailableError):
        parse_feed(b"not xml at all", "example")


# --- walk, driven with a dict ----------------------------------------------------------------


def test_the_walk_emits_rows_and_writes_state_after_the_last_row():
    state, stats = {}, dict(EMPTY_STATS)
    rows = _iter_rows(_posts(), NODE_SET, state, stats)

    next(rows)
    assert state == {}, "state must not advance while rows are still being yielded"
    all_rows = list(rows)

    assert [row["id"] for row in all_rows] == ALL_IDS
    assert all(row["_deleted"] is False for row in all_rows)
    assert all(row[NODE_SET_COLUMN] == NODE_SET for row in all_rows)
    assert state == {"v": 1, "members": ALL_IDS}
    assert stats == {**EMPTY_STATS, "synced": 3}


def test_the_rows_carry_the_post_fields():
    (row,) = [row for row in _iter_rows(_posts(), NODE_SET, {}, dict(EMPTY_STATS)) if row["id"] == "substack:b"]

    assert row["title"] == "Second"
    assert row["content"] == "Post B"
    assert row["url"] == "https://example.substack.com/p/b"
    assert row["pubDate"] == "2026-06-02T09:00:00+00:00"
    assert row["_deleted"] is False
    assert row[NODE_SET_COLUMN] == NODE_SET


def test_a_member_the_feed_no_longer_contains_is_tombstoned_once():
    state = {}
    list(_iter_rows(_posts(), NODE_SET, state, dict(EMPTY_STATS)))
    stats = dict(EMPTY_STATS)

    remaining = _feed(
        [
            _item("a", "First", "Mon, 01 Jun 2026 09:00:00 +0000", "Post A"),
            _item("c", "Third", "Wed, 03 Jun 2026 09:00:00 +0000", "Post C"),
        ]
    )
    rows = list(_iter_rows(_posts(remaining), NODE_SET, state, stats))

    assert rows[-1] == {"id": "substack:b", "_deleted": True}
    assert [row["id"] for row in rows if not row["_deleted"]] == ["substack:a", "substack:c"]
    assert (stats["deleted"], state["members"]) == (1, ["substack:a", "substack:c"])
    assert [r for r in _iter_rows(_posts(remaining), NODE_SET, state, dict(EMPTY_STATS)) if r["_deleted"]] == []


def test_an_empty_feed_is_a_complete_listing_and_forgets_every_post():
    state = {}
    list(_iter_rows(_posts(), NODE_SET, state, dict(EMPTY_STATS)))
    stats = dict(EMPTY_STATS)

    rows = list(_iter_rows([], NODE_SET, state, stats))

    assert [row["id"] for row in rows if row["_deleted"]] == ALL_IDS
    assert (stats["deleted"], state["members"]) == (3, [])


def test_check_active_runs_before_each_row_and_its_error_is_not_a_failed_post():
    calls = []

    def revoked():
        calls.append(1)
        if len(calls) == 2:
            raise PermissionError("access revoked")

    state, stats = {}, dict(EMPTY_STATS)
    with pytest.raises(PermissionError, match="access revoked"):
        list(_iter_rows(_posts(), NODE_SET, state, stats, check_active=revoked))

    assert (len(calls), state, stats["synced"]) == (2, {}, 1)


# --- through a real dlt pipeline -------------------------------------------------------------


def _pipeline(tmp_path):
    import dlt

    return dlt.pipeline(
        pipeline_name="substack_test",
        destination=dlt.destinations.sqlalchemy(f"sqlite:///{tmp_path / 'a.db'}"),
        dataset_name="substack",
        pipelines_dir=str(tmp_path / "pipelines"),
    )


def _run(tmp_path, source, table: str = TABLE) -> dict[str, str]:
    pipeline = _pipeline(tmp_path)
    pipeline.run(source, columns=DOCUMENT_COLUMN_HINTS)
    query = f'SELECT id, content FROM "{table}" ORDER BY id'
    with pipeline.sql_client() as sql, sql.execute_query(query) as cursor:
        return {row[0]: row[1] for row in cursor.fetchall()}


def _source(**kwargs):
    return substack_source(publication="example", resource_name=kwargs.pop("resource_name", TABLE), **kwargs)


def test_sync_edit_and_delete_through_real_dlt_runs(tmp_path):
    first = _source(fetch=lambda url: FEED)
    assert list(_run(tmp_path, first)) == ALL_IDS
    assert first.cognee_sync_stats == {**EMPTY_STATS, "synced": 3}

    quiet = _source(fetch=lambda url: FEED)
    assert _run(tmp_path, quiet) == {
        "substack:a": "Post A",
        "substack:b": "Post B",
        "substack:c": "Post C",
    }
    assert quiet.cognee_sync_stats == {**EMPTY_STATS, "synced": 3}

    edited = _feed(
        [
            _item("a", "First", "Mon, 01 Jun 2026 09:00:00 +0000", "Post A edited"),
            _item("b", "Second", "Tue, 02 Jun 2026 09:00:00 +0000", "Post B"),
            _item("c", "Third", "Wed, 03 Jun 2026 09:00:00 +0000", "Post C"),
        ]
    )
    change = _source(fetch=lambda url: edited)
    assert _run(tmp_path, change)["substack:a"] == "Post A edited"

    deleted = _feed(
        [
            _item("a", "First", "Mon, 01 Jun 2026 09:00:00 +0000", "Post A edited"),
            _item("c", "Third", "Wed, 03 Jun 2026 09:00:00 +0000", "Post C"),
        ]
    )
    removing = _source(fetch=lambda url: deleted)
    assert list(_run(tmp_path, removing)) == ["substack:a", "substack:c"]
    assert removing.cognee_sync_stats["deleted"] == 1


def test_an_empty_feed_forgets_everything_through_real_runs(tmp_path):
    _run(tmp_path, _source(fetch=lambda url: FEED))

    emptied = _source(fetch=lambda url: _feed([], empty=True))
    assert _run(tmp_path, emptied) == {}
    assert emptied.cognee_sync_stats["deleted"] == 3


def test_a_feed_that_fails_between_runs_forgets_nothing(tmp_path):
    from dlt.pipeline.exceptions import PipelineStepFailed

    _run(tmp_path, _source(fetch=lambda url: FEED))

    def broken(url):
        raise SubstackFeedUnavailableError("feed down")

    with pytest.raises(PipelineStepFailed, match="feed down"):
        _run(tmp_path, _source(fetch=broken))
    assert _source(fetch=broken).cognee_sync_stats == EMPTY_STATS
