"""The Substack source reads a feed incrementally and forgets a deleted post.

The walker (``_iter_rows``) is driven with a plain dict for state and pre-parsed feed
entries; the resource is exercised through a real dlt pipeline on SQLite with an injected
``load_entries``, so no test touches the network or needs feedparser installed.
"""

import pytest

from cognee_connector_substack import source as substack_module
from cognee_connector_substack import substack_source
from cognee_connector_substack.source import (
    SubstackParseError,
    _content_hash,
    _entry_row,
    _is_partial,
    _iter_rows,
    _strip_html,
)
from cognee_connectors_core.dlt_conventions import (
    DOCUMENT_COLUMN_HINTS,
    DOCUMENT_SOURCE_ATTR,
    PIPELINE_SCOPE_ATTR,
)

TABLE = "substack_test"
VERSION_GUARD = (
    "Substack sync requires a Cognee build that reads per-row node sets and "
    "structure (DOCUMENT_SYNC_VERSION >= 3). Upgrade Cognee before syncing."
)
EMPTY_STATS = {"synced": 0, "new": 0, "changed": 0, "unchanged": 0, "deleted": 0}

ENTRIES = [
    {
        "id": "https://example.substack.com/p/first",
        "url": "https://example.substack.com/p/first",
        "title": "First post",
        "content": "<p>Hello from the engine.</p>",
        "pub_date": "2024-01-01T00:00:00Z",
    },
    {
        "id": "https://example.substack.com/p/second",
        "url": "https://example.substack.com/p/second",
        "title": "Second post",
        "content": "<p>More news.</p>",
        "pub_date": "2024-01-02T00:00:00Z",
    },
]

ALL_IDS = [e["id"] for e in ENTRIES]


def _rows(entries, state=None, stats=None, check_active=None) -> list[dict]:
    stats = dict(EMPTY_STATS) if stats is None else stats
    return list(_iter_rows(entries, {} if state is None else state, stats, check_active))


def _row(entry) -> dict:
    (row,) = [r for r in _rows([entry]) if not r["_deleted"]]
    return row


def _entry(overrides: dict) -> dict:
    base = dict(ENTRIES[0])
    base.update(overrides or {})
    return base


# --- HTML stripping and partial detection ---------------------------------------------------


def test_strip_html_removes_tags_preserves_text():
    assert _strip_html("<p>Hello <b>world</b>.</p>") == "Hello world."


def test_strip_html_escapes_entities():
    assert _strip_html("<p>A &amp; B</p>") == "A & B"


def test_strip_html_collapses_whitespace():
    assert _strip_html("  one\n   two  ") == "one two"


def test_strip_html_separates_block_text_with_newlines():
    assert _strip_html("<p>one</p><p>two</p>") == "one\ntwo"


def test_strip_html_empty_is_empty():
    assert _strip_html("") == ""
    assert _strip_html(None) == ""


@pytest.mark.parametrize(
    ("content", "title", "expected"),
    [
        ("This post is for paid subscribers only.", "The big one", True),
        ("Subscribe to keep reading.", "Another", True),
        ("Short intro.", "Tiny", True),
        # A full article, clearly longer than the 200-char truncation floor.
        (
            "<p>" + "A complete article body with enough words to pass the truncation "
            "floor and be ingested as a full, searchable post. " * 6 + "</p>",
            "Full",
            False,
        ),
    ],
)
def test_is_partial_heuristic(content, title, expected):
    assert _is_partial(content, title) is expected


def test_entry_row_builds_the_document_shape():
    row = _entry_row(_entry({"content": "<p>" + "word " * 60 + "</p>"}))
    assert set(row) == {"id", "url", "title", "content", "pubDate", "is_partial"}
    assert row["id"] == "https://example.substack.com/p/first"
    assert row["content"].startswith("word word")
    assert row["pubDate"] == "2024-01-01T00:00:00Z"
    assert row["is_partial"] is False


def test_a_short_post_is_flagged_partial():
    assert _entry_row(_entry({}))["is_partial"] is True


def test_entry_row_requires_an_id():
    with pytest.raises(SubstackParseError):
        _entry_row({"title": "No id"})
    with pytest.raises(SubstackParseError):
        _entry_row({})


# --- factory ---------------------------------------------------------------------------------


def test_the_resource_is_a_merge_resource_tagged_for_document_ingestion():
    resource = substack_source(publication="example", resource_name=TABLE)

    assert resource.name == TABLE
    assert getattr(resource, DOCUMENT_SOURCE_ATTR) == "substack"
    assert getattr(resource, PIPELINE_SCOPE_ATTR) == TABLE
    hints = resource.compute_table_schema()
    assert hints["write_disposition"] == "merge"
    assert hints["columns"]["_deleted"]["hard_delete"] is True
    assert resource.cognee_sync_stats == {}


def test_the_default_name_follows_the_publication():
    assert substack_source(publication="example").name == "substack_example"
    assert substack_source(publication="example.substack.com/").name == "substack_example"
    assert substack_source(publication="example", resource_name=TABLE).name == TABLE


@pytest.mark.parametrize("publication", ["", "  ", "/", None])
def test_a_bad_publication_is_refused(publication):
    with pytest.raises(ValueError, match="publication"):
        substack_source(publication=publication)


@pytest.mark.parametrize("name", ["", "  ", 3])
def test_a_bad_resource_name_is_refused(name):
    with pytest.raises(ValueError, match="resource_name must be a non-empty string"):
        substack_source(publication="example", resource_name=name)


def test_an_older_core_without_structure_support_is_refused(monkeypatch):
    monkeypatch.setattr(substack_module.dlt_utils, "host_document_sync_version", lambda: 2)

    with pytest.raises(RuntimeError) as refused:
        substack_source(publication="example")

    assert str(refused.value) == VERSION_GUARD


# --- walk ------------------------------------------------------------------------------------


def test_new_posts_are_yielded_in_feed_order():
    stats = dict(EMPTY_STATS)
    rows = _rows(ENTRIES, stats=stats)

    assert [r["id"] for r in rows] == ALL_IDS
    assert all(not r["_deleted"] for r in rows)
    assert stats["new"] == 2 and stats["synced"] == 2 and stats["deleted"] == 0


def test_unchanged_posts_are_skipped_on_a_second_run():
    state = {}
    _rows(ENTRIES, state=state)
    stats = dict(EMPTY_STATS)

    rows = _rows(ENTRIES, state=state, stats=stats)

    assert rows == []
    assert stats["unchanged"] == 2 and stats["synced"] == 0
    assert state["members"] == sorted(ALL_IDS)


def test_a_changed_post_is_re_yielded():
    state = {}
    _rows(ENTRIES, state=state)
    changed = _entry({"content": "<p>Edited body.</p>"})
    stats = dict(EMPTY_STATS)

    rows = _rows([changed, ENTRIES[1]], state=state, stats=stats)

    assert [r["id"] for r in rows] == [changed["id"]]
    assert stats["changed"] == 1 and stats["unchanged"] == 1 and stats["synced"] == 1


def test_a_deleted_post_is_tombstoned_once():
    state = {}
    _rows(ENTRIES, state=state)
    stats = dict(EMPTY_STATS)

    rows = _rows([ENTRIES[1]], state=state, stats=stats)

    assert rows[-1] == {"id": ALL_IDS[0], "_deleted": True}
    assert stats["deleted"] == 1 and stats["unchanged"] == 1
    assert [r for r in _rows([ENTRIES[1]], state=state) if r["_deleted"]] == []
    assert state["members"] == [ALL_IDS[1]]


def test_state_is_written_after_the_last_row_and_not_before():
    state, stats = {}, dict(EMPTY_STATS)
    rows = _iter_rows(ENTRIES, state, stats)

    next(rows)
    assert state == {}, "state must not advance while rows are still being yielded"
    list(rows)

    assert state["members"] == sorted(ALL_IDS)
    assert state["by_id"][ALL_IDS[0]] == _content_hash(_entry_row(ENTRIES[0]))
    assert state["last_pub_date"] == "2024-01-02T00:00:00Z"
    assert stats == {**EMPTY_STATS, "synced": 2, "new": 2}


def test_a_deleted_post_sets_last_pub_date_to_the_newest_remaining():
    state = {}
    _rows(ENTRIES, state=state)

    rows = _rows([ENTRIES[0]], state=state)

    assert rows[-1]["_deleted"] is True
    assert state["last_pub_date"] == "2024-01-01T00:00:00Z"


def test_check_active_runs_and_its_error_aborts():
    calls = []

    def revoked():
        calls.append(1)
        if len(calls) == 2:
            raise PermissionError("access revoked")

    with pytest.raises(PermissionError, match="access revoked"):
        _rows(ENTRIES, check_active=revoked)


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


def _source(tmp_path, entries, **kwargs):
    return substack_source(
        publication="example",
        resource_name=kwargs.pop("resource_name", TABLE),
        load_entries=lambda publication, client: entries,
        **kwargs,
    )


def test_sync_edit_and_delete_through_real_dlt_runs(tmp_path):
    first = _source(tmp_path, ENTRIES)
    assert list(_run(tmp_path, first)) == ALL_IDS
    assert first.cognee_sync_stats == {**EMPTY_STATS, "new": 2, "synced": 2}

    quiet = _source(tmp_path, ENTRIES)
    assert _run(tmp_path, quiet) == {
        ENTRIES[0]["id"]: "Hello from the engine.",
        ENTRIES[1]["id"]: "More news.",
    }
    assert quiet.cognee_sync_stats["synced"] == 0
    assert quiet.cognee_sync_stats["unchanged"] == 2

    edited = [ENTRIES[0] | {"content": "<p>Edited body.</p>"}, ENTRIES[1]]
    changed = _source(tmp_path, edited)
    assert _run(tmp_path, changed)[ALL_IDS[0]] == "Edited body."

    deleted = _source(tmp_path, [ENTRIES[1]])
    assert list(_run(tmp_path, deleted)) == [ALL_IDS[1]]
    assert deleted.cognee_sync_stats["deleted"] == 1


def test_two_resource_names_in_one_dataset_stay_apart(tmp_path):
    other = [
        ENTRIES[0]
        | {"id": "https://other.substack.com/p/x", "url": "https://other.substack.com/p/x"}
    ]
    _run(tmp_path, _source(tmp_path, ENTRIES, resource_name="substack_a"), "substack_a")
    _run(tmp_path, _source(tmp_path, other, resource_name="substack_b"), "substack_b")

    _run(tmp_path, _source(tmp_path, [ENTRIES[1]], resource_name="substack_a"), "substack_a")
    assert list(
        _run(tmp_path, _source(tmp_path, other, resource_name="substack_b"), "substack_b")
    ) == ["https://other.substack.com/p/x"]
