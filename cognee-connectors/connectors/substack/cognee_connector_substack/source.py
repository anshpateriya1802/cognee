"""Substack connector for cognee: a ``dlt`` source that syncs a publication's RSS feed.

Substack publishes every post as RSS at ``https://<publication>.substack.com/feed``
(RSS 2.0, ``content:encoded`` carrying the post body). The feed needs no auth, so the
connector is a *local* provider like Obsidian: there is no account, no token, no OAuth
flow and no webhook. A feed is the whole publication — a host cannot later select posts
without re-syncing — so ``substack_source`` syncs the publication, one row per post::

    import cognee
    from cognee_connector_substack import substack_source

    await cognee.remember(
        substack_source(publication="my-publication"),
        dataset_name="my_substack",
        primary_key="id",
        write_disposition="merge",
        max_rows_per_table=0,
    )

Design
------
* **Transport**: plain ``httpx`` for the feed fetch, ``feedparser`` for the parse; both
  are imported lazily inside the fetch/parse helper so the module (and the contract
  object) import without them. ``http_client`` and ``load_entries`` are injection
  points for tests.
* **Incremental**: each run parses the whole feed (cheap). A post is only re-yielded
  when its id is new or its content hash changed since the last complete run; an
  unchanged post is skipped. The latest ``pubDate`` is recorded as the cursor.
* **Forget-on-delete**: a post that was published on the last complete run and is
  missing from the current feed is emitted as a ``_deleted`` tombstone, so deleting a
  post upstream removes it from the graph on the next sync. The missing-member diff is
  computed after the feed parse, so a failed fetch aborts before any tombstone.
* **Paywalled / truncated posts** are flagged with ``is_partial`` rather than silently
  ingested as clipped text (see ``_is_partial``).

Limitations
-----------
* A feed is the whole publication: there is no per-post selection.
* Substack's feed carries the full archive of *recent* posts; a publication whose feed
  truncates its backlog would age older posts as deleted (documented in the README).
* Attachments/images are not downloaded; only the post text is synced.
"""

from __future__ import annotations

import hashlib
import html
import logging
import re
from collections.abc import Callable
from typing import Any

from cognee_connectors_core import dlt_conventions as dlt_utils
from cognee_connectors_core.dlt_conventions import (
    DOCUMENT_SOURCE_ATTR,
    PIPELINE_SCOPE_ATTR,
)

logger = logging.getLogger(__name__)

# Substack serves each publication as RSS 2.0 at /feed.
FEED_PATH = "/feed"

# A subscriber-only/truncated post's `content:encoded` is short, or ends in one of
# these gate phrases. Used by _is_partial; flagged, never silently clipped.
_PARTIAL_PHRASES = (
    "subscriber",
    "paid subscribers",
    "subscribe",
    "sign up",
    "read more",
    "this post is for",
)
_PARTIAL_MIN_CHARS = 200


class SubstackFeedError(RuntimeError):
    """The publication's feed could not be fetched or parsed; nothing was synced."""


class SubstackParseError(SubstackFeedError):
    """The feed body could not be parsed as RSS/Atom."""


_BLOCK_TAGS = frozenset(
    {"p", "br", "div", "li", "h1", "h2", "h3", "blockquote", "pre", "table", "tr", "ul", "ol"}
)
_TAG_SPLIT_RE = re.compile(r"(<[^>]+>)")
_TAG_NAME_RE = re.compile(r"</?\s*([a-zA-Z][a-zA-Z0-9]*)")
_WS_RE = re.compile(r"[ \t\r\f\v\xa0\n]+")
# Marker for a block boundary; swapped to a newline after whitespace collapse, so an
# original newline in the HTML collapses to a space while a block separator survives.
_BLOCK_MARKER = "\x00"


def _strip_html(html_text: str) -> str:
    """HTML to text: tags stripped, entities unescaped, whitespace collapsed.

    Inline tags are removed without leaving a gap; block-level tags separate text with a
    newline so words from different blocks never fuse.
    """
    if not html_text:
        return ""
    parts: list[str] = []
    for chunk in _TAG_SPLIT_RE.split(html_text):
        if not chunk:
            continue
        if chunk.startswith("<"):
            match = _TAG_NAME_RE.match(chunk)
            if match and match.group(1).lower() in _BLOCK_TAGS:
                parts.append(_BLOCK_MARKER)
            continue
        parts.append(chunk)
    # Collapse whitespace (including any original newlines) to a single space first; then
    # restore the block separators, which the collapse must not eat.
    text = html.unescape("".join(parts))
    text = _WS_RE.sub(" ", text).replace(_BLOCK_MARKER, "\n")
    lines = [line.strip() for line in text.split("\n")]
    return "\n".join(line for line in lines if line).strip()


def _is_partial(content: str, title: str) -> bool:
    """True for a paywalled/truncated post whose content is clipped.

    Substack's feed truncates ``content:encoded`` for subscriber-only posts to a short
    intro. Marking them keeps clipped text out of the graph as full posts: they are
    ingested as ordinary documents but flagged with ``is_partial``.
    """
    lowered = (content + " " + title).lower()
    return len(lowered) < _PARTIAL_MIN_CHARS or any(
        phrase in lowered for phrase in _PARTIAL_PHRASES
    )


def _entry_row(entry: dict[str, Any]) -> dict[str, Any]:
    """One document row from one parsed feed entry."""
    post_id = entry.get("id") or entry.get("url")
    if not post_id:
        raise SubstackParseError("Substack feed entry has no id or link.")
    content = _strip_html(entry.get("content") or "")
    title = (entry.get("title") or "").strip()
    return {
        "id": str(post_id),
        "url": entry.get("url") or "",
        "title": title,
        "content": content,
        "pubDate": entry.get("pub_date") or "",
        "is_partial": _is_partial(content, title),
    }


def _load_entries(publication: str, http_client: Any = None) -> list[dict[str, Any]]:
    """Fetch and parse a Substack publication's RSS feed.

    ``http_client`` is an ``httpx`` client (mainly a test-injection point); when
    omitted one is built for this call. Returns one dict per entry with keys ``id``,
    ``url``, ``title``, ``content`` (stripped text), ``pub_date`` (ISO 8601) and
    ``is_partial``. Raises :class:`SubstackFeedError` on any failure, before any row.
    """
    import httpx

    url = f"https://{publication}{FEED_PATH}"
    try:
        owned_client = None if http_client is not None else httpx.Client(timeout=30.0)
    except Exception as error:  # pragma: no cover - client construction can raise
        raise SubstackFeedError(f"Could not build an HTTP client for {url!r}: {error}") from error
    try:
        try:
            response = (http_client or owned_client).get(url)
            response.raise_for_status()
        except Exception as error:
            raise SubstackFeedError(
                f"Substack feed {url!r} could not be fetched: {error}"
            ) from error
        try:
            import feedparser

            parsed = feedparser.parse(response.text)
        except Exception as error:
            raise SubstackParseError(
                f"Substack feed {url!r} could not be parsed: {error}"
            ) from error
        if parsed.bozo and not parsed.entries:
            raise SubstackParseError(
                f"Substack feed {url!r} could not be parsed: {parsed.bozo_exception}"
            )
        return [_entry_row(_feed_entry(entry)) for entry in parsed.entries]
    finally:
        if owned_client is not None:
            owned_client.close()


def _feed_entry(entry: Any) -> dict[str, Any]:
    """Normalize one feedparser entry into the dict ``_entry_row`` expects."""
    title = getattr(entry, "title", "") or ""
    url = getattr(entry, "link", "") or ""
    post_id = getattr(entry, "id", "") or url or title
    content = ""
    for candidate in getattr(entry, "content", []) or []:
        value = getattr(candidate, "value", "") or ""
        if value:
            content = value
            break
    if not content:
        content = getattr(entry, "summary", "") or ""
    pub_date = getattr(entry, "published", "") or getattr(entry, "updated", "") or ""
    return {
        "id": str(post_id),
        "url": url,
        "title": str(title),
        "content": str(content),
        "pub_date": str(pub_date),
    }


def _content_hash(row: dict[str, Any]) -> str:
    return hashlib.sha256(
        "\n".join(
            (
                row.get("title") or "",
                row.get("url") or "",
                row.get("content") or "",
                str(row.get("is_partial", False)),
            )
        ).encode("utf-8")
    ).hexdigest()


def _iter_rows(
    entries: list[dict[str, Any]],
    state: dict,
    stats: dict[str, int],
    check_active: Callable[[], None] | None = None,
):
    """Yield a row per new/changed post, then a tombstone per deleted post.

    ``entries`` is the parsed feed (one dict per post, as produced by
    ``_entry_row``). ``state`` (from ``dlt.current.resource_state()``) holds the ids of
    the posts the last complete run published (``members``), their content hashes
    (``by_id``) and the latest ``pubDate`` seen (``last_pub_date``). The state is
    written after the last row, so a run that raises keeps the old state.
    """
    stats.clear()
    stats.update(synced=0, new=0, changed=0, unchanged=0, deleted=0)

    previous_by_id = state.get("by_id") or {}
    previous_members = set(state.get("members") or [])
    current_by_id: dict[str, str] = {}
    current_members: list[str] = []
    last_pub_date = ""

    for entry in entries:
        if check_active is not None:
            check_active()
        row = _entry_row(entry)
        post_id = row["id"]
        content_hash = _content_hash(row)
        current_by_id[post_id] = content_hash
        current_members.append(post_id)
        if row.get("pubDate") and row["pubDate"] > last_pub_date:
            last_pub_date = row["pubDate"]

        if post_id not in previous_by_id:
            stats["new"] += 1
            stats["synced"] += 1
            yield {**row, "_deleted": False}
        elif previous_by_id[post_id] != content_hash:
            stats["changed"] += 1
            stats["synced"] += 1
            yield {**row, "_deleted": False}
        else:
            stats["unchanged"] += 1

    deleted_ids = sorted(previous_members - set(current_by_id))
    for post_id in deleted_ids:
        if check_active is not None:
            check_active()
        stats["deleted"] += 1
        yield {"id": post_id, "_deleted": True}

    state["members"] = sorted(current_members)
    state["by_id"] = current_by_id
    state["last_pub_date"] = last_pub_date
    logger.info(
        "Substack: %d post(s) synced (%d new, %d changed, %d unchanged), %d deletion(s).",
        stats["synced"],
        stats["new"],
        stats["changed"],
        stats["unchanged"],
        stats["deleted"],
    )


def substack_source(
    *,
    publication: str,
    resource_name: str | None = None,
    check_active: Callable[[], None] | None = None,
    http_client: Any = None,
    load_entries: Callable[[str, Any], list[dict[str, Any]]] | None = None,
):
    """Return a ``dlt`` resource yielding one row per new/changed Substack post.

    Hand the result to ``cognee.remember(...)`` with ``write_disposition="merge"`` and
    ``primary_key="id"``.

    Args:
        publication: The Substack publication slug, e.g. ``"my-publication"`` for
            ``https://my-publication.substack.com``.
        resource_name: Names the staging table and the sync state. Defaults to
            ``substack_<publication>``.
        check_active: Host authorization checkpoint, called before a post is read and
            before each row is published.
        http_client: Pre-built ``httpx`` client (mainly a test-injection point); when
            omitted one is built for this sync.
        load_entries: Overridable feed loader, ``(publication, http_client) -> [row]``,
            returning rows already in the ``_entry_row`` shape. Test injection point.
    """
    import dlt

    dlt_utils.require_document_sync_version(
        3, provider="Substack", feature="reads per-row node sets and structure"
    )

    publication = (publication or "").strip().strip("/").split("/")[0].split(".")[0]
    if not publication:
        raise ValueError("publication must be a non-empty Substack slug.")
    if resource_name is None:
        resource_name = f"substack_{publication}"
    elif not isinstance(resource_name, str) or not resource_name.strip():
        raise ValueError("resource_name must be a non-empty string.")

    loader = load_entries or _load_entries
    stats: dict[str, int] = {}

    @dlt.resource(
        name=resource_name,
        primary_key="id",
        write_disposition="merge",
        columns={"_deleted": {"data_type": "bool", "hard_delete": True}},
    )
    def substack_posts():
        entries = loader(publication, http_client)
        rows = _iter_rows(entries, dlt.current.resource_state(), stats, check_active)
        yield from dlt_utils.guarded_rows(rows, check_active)

    resource = substack_posts()
    setattr(resource, DOCUMENT_SOURCE_ATTR, "substack")
    setattr(resource, PIPELINE_SCOPE_ATTR, resource_name)
    resource.cognee_sync_stats = stats
    return resource
