"""Substack connector for cognee: a ``dlt`` source that turns a publication's posts into memory.

A Substack publication publishes an RSS feed at ``https://<publication>.substack.com/feed``.
This source reads that feed (public, no account, no token), and turns every post into one
document row::

    import cognee
    from cognee_connector_substack import substack_source

    await cognee.remember(
        substack_source(publication="example"),
        dataset_name="substack",
        primary_key="id",
        write_disposition="merge",   # REQUIRED, the add pipeline defaults to "replace"
        max_rows_per_table=0,
    )

Design
------
* **Rows** are flat ``{id, title, content, url, pubDate, _deleted, cognee_node_set}``. The id
  is ``substack:<guid>`` (the post's stable feed guid, its link when there is no guid). The
  content is the post body HTML stripped to text; ``pubDate`` is the post's publication time
  in RFC 3339 form. Every post is tagged with the node set ``substack:<publication>`` so a
  ``recall`` can be scoped to Substack or to one publication.
* **No cursor.** Every run reads the whole feed in full. A post whose content did not change
  makes the same row, cognee recognises it by its content hash, and nothing is extracted again,
  so a quiet sync costs the feed read and no LLM calls. ``pubDate`` is carried on each row for
  reference and ordering but is not used as a cursor, because a post can be edited after
  publication and a publication can move posts between feed pages.
* **Forget-on-delete.** Substack's feed gives no reliable delete signal: an unpublished post
  simply disappears from the feed. So a post that a complete feed read no longer contains is
  emitted as a ``_deleted`` tombstone, exactly like a post the publication unpublished. A post
  that fell out of the feed for any other reason (a typo in ``publication`` that now selects a
  different feed) is forgotten the same way; the README documents the gap.
* **One feed per resource_name.** The first run stores the feed URL it read, and a run under
  another publication is refused, because it would forget the first publication's rows.

Privacy
-------
This connector reads published newsletter posts. Nothing is fetched until you construct a source
and call ``remember``. The post text goes to your configured LLM and embedding providers during
cognify, like any document you add to cognee, and anyone with read access to the target dataset
can read it.

A note on paywalled posts: Substack's feed may deliver a truncated or gated version of a
subscriber-only post (``content:encoded`` is clipped there). This connector ingests exactly what
the feed provides and does not guess whether a post is gated, so a truncated post is stored as
truncated; the README documents this as a gap.
"""

from __future__ import annotations

import logging
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any
from xml.etree import ElementTree

from cognee_connectors_core import dlt_conventions as dlt_utils
from cognee_connectors_core.dlt_conventions import DOCUMENT_SOURCE_ATTR, NODE_SET_COLUMN

logger = logging.getLogger(__name__)

# The RSS content-namespace tag that carries a post's full body.
CONTENT_NS = "{http://purl.org/rss/1.0/modules/content/}encoded"
# A user agent a Substack feed answers and does not block; urllib's default is refused.
_USER_AGENT = "cognee-substack-connector/0.1"
_NETWORK_TIMEOUT = 30


class SubstackSourceError(RuntimeError):
    """Base class of the errors this source raises."""


class SubstackFeedUnavailableError(SubstackSourceError):
    """The feed could not be fetched (network/HTTP error) or is not parseable XML."""


class SubstackFeedFormatError(SubstackSourceError):
    """The document parsed as XML but is not an RSS or Atom feed with posts."""


# ---------------------------------------------------------------------------
# Feed address
# ---------------------------------------------------------------------------
def _feed_url(publication: str) -> str:
    """The RSS feed URL for a ``publication``, which may be a slug or a full URL.

    Accepts ``"example"``, ``"example.substack.com"``, ``"https://example.substack.com"``
    and a full feed URL (``.../feed``), returned unchanged. A public URL scheme other than
    http(s) is refused, because the fetch code never follows redirects and must not be
    pointed at a non-HTTP scheme.
    """
    value = (publication or "").strip()
    if not value:
        raise ValueError("substack_source needs a publication (its Substack slug or URL)")
    lowered = value.lower()
    if lowered.startswith("http://") or lowered.startswith("https://"):
        scheme, _, rest = value.partition("://")
        host = rest.split("/", 1)[0]
        if not host or not host.endswith(".substack.com"):
            raise ValueError(
                "publication must be a Substack URL (on *.substack.com), not a bare feed URL"
            )
        if "/feed" not in rest.split("?", 1)[0]:
            value = value.rstrip("/") + "/feed"
        return value
    if "." in value or "/" in value or ":" in value:
        # A hostname with a port or path would build a URL the fetch would hit.
        raise ValueError("publication must be a slug or a Substack URL (e.g. \"example\")")
    return f"https://{value}.substack.com/feed"


def _slug_from_url(url: str) -> str:
    """The publication slug from a feed URL (the ``*.substack.com`` label)."""
    host = url.split("://", 1)[1].split("/", 1)[0] if "://" in url else url
    return host.split(".", 1)[0]


# ---------------------------------------------------------------------------
# Fetching
# ---------------------------------------------------------------------------
def _fetch_default(url: str) -> bytes:
    """Fetches ``url`` bytes, refusing redirects and non-2xx answers (standard library)."""
    request = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=_NETWORK_TIMEOUT) as response:
            status = getattr(response, "status", 200)
            if not 200 <= status < 300:
                raise SubstackFeedUnavailableError(
                    f"Substack feed {url} answered HTTP {status}"
                )
            return response.read()
    except urllib.error.HTTPError as error:
        raise SubstackFeedUnavailableError(
            f"Substack feed {url} answered HTTP {error.code}"
        ) from None
    except urllib.error.URLError as error:
        raise SubstackFeedUnavailableError(
            f"Substack feed {url} could not be fetched: {error.reason}"
        ) from None
    except TimeoutError as error:
        raise SubstackFeedUnavailableError(
            f"Substack feed {url} timed out after {_NETWORK_TIMEOUT}s"
        ) from None


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------
class _HTMLToText(HTMLParser):
    """One ``HTMLParser`` pass that yields the visible text of an HTML fragment."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in ("script", "style"):
            self._skip += 1
        if tag in ("p", "br", "div", "section", "li", "h1", "h2", "h3", "h4", "blockquote"):
            self._parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in ("script", "style") and self._skip:
            self._skip -= 1

    def handle_data(self, data: str) -> None:
        if not self._skip and data:
            self._parts.append(data)

    def text(self) -> str:
        lines = [" ".join(line.split()) for line in "".join(self._parts).splitlines()]
        return "\n".join(line for line in lines if line)


def _strip_html(html: str) -> str:
    """The visible text of ``html``, unescaped, light on markup."""
    parser = _HTMLToText()
    try:
        parser.feed(html)
        parser.close()
    except Exception:  # malformed HTML must never fail the whole feed
        return ""
    return parser.text()


def _no_namespace(tag: str) -> str:
    """``{namespace}local`` -> ``local``; unused beyond the content tag's explicit handling."""
    return tag.rsplit("}", 1)[-1] if tag.startswith("{") else tag


def _feed_items(root: ElementTree.Element) -> list[ElementTree.Element] | None:
    """The post items of an RSS or Atom document root, or ``None`` when it is neither.

    ``None`` means the document is not a feed at all (a wrongly-pointed, non-feed page);
    ``[]`` means it is a valid feed with no posts yet (a complete, empty listing).
    """
    tag = _no_namespace(root.tag)
    if tag == "rss":  # RSS 2.0 and successors
        channel = root.find("channel")
        return list(channel.findall("item")) if channel is not None else []
    if tag == "feed":  # Atom
        return list(root.findall("{http://www.w3.org/2005/Atom}entry"))
    return None


def parse_feed(data: bytes | str, publication: str) -> list[dict[str, Any]]:
    """Parse a Substack feed document into a list of post records.

    A post record is ``{id, title, content, url, pub_date}`` where ``pub_date`` is an RFC
    3339 string (or ``""`` when the feed gives none). Posts are ordered by publication time
    ascending, then by id, so the rows are deterministic byte for byte. A document that is
    not XML raises :class:`SubstackFeedUnavailableError`; a document that is XML but is not
    an RSS or Atom feed with any post raises :class:`SubstackFeedFormatError`.
    """
    if isinstance(data, str):
        data = data.encode("utf-8")
    try:
        root = ElementTree.fromstring(data)
    except ElementTree.ParseError as error:
        raise SubstackFeedUnavailableError(
            f"The Substack feed for {publication} is not a usable XML feed: {error}"
        ) from None

    items = _feed_items(root)
    if items is None:
        raise SubstackFeedFormatError(
            f"The document at the Substack feed for {publication} is neither RSS nor Atom"
        )

    posts: list[dict[str, Any]] = []
    if not items:
        # A valid feed with no posts is a complete, empty listing: the next run forgets
        # every post it synced. A non-feed document was already refused above.
        return []
    for item in items:
        tag = _no_namespace(item.tag)
        if tag == "item":
            guid = _text(item, "guid") or _text(item, "id")
            link = _text(item, "link")
            title = _text(item, "title") or "Untitled post"
            body = _text(item, CONTENT_NS) or _text(item, "description")
            raw_date = _text(item, "pubDate") or _text(item, "published") or _text(
                item, "updated"
            )
        else:  # Atom entry
            guid = _text(item, "{http://www.w3.org/2005/Atom}id") or _text(item, "guid")
            link = _text(item, "{http://www.w3.org/2005/Atom}link")
            title = _text(item, "{http://www.w3.org/2005/Atom}title") or "Untitled post"
            body = _text(item, "{http://www.w3.org/2005/Atom}content") or _text(
                item, "{http://www.w3.org/2005/Atom}summary"
            )
            raw_date = _text(item, "{http://www.w3.org/2005/Atom}published") or _text(
                item, "{http://www.w3.org/2005/Atom}updated"
            )
        if not guid and not link:
            continue
        posts.append(
            {
                "id": f"substack:{guid or link}",
                "title": title,
                "content": _strip_html(body) or title,
                "url": link,
                "pub_date": _normalize_date(raw_date),
            }
        )

    if not posts:
        raise SubstackFeedFormatError(
            f"The Substack feed for {publication} contains no posts"
        )
    posts.sort(key=lambda post: (post["pub_date"], post["id"]))
    return posts


def _text(elem: ElementTree.Element, name: str) -> str:
    """The stripped text of the first child named ``name``, or ``""``."""
    child = elem.find(name)
    if child is None:
        return ""
    text = child.text or ""
    return text.strip()


def _normalize_date(raw: str) -> str:
    """``raw`` to an RFC 3339 string, or ``""`` when it cannot be parsed.

    Dates sort chronologically as plain strings, so the empty string (no date) sorts first.
    """
    if not raw:
        return ""
    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError, OverflowError):
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# The walk
# ---------------------------------------------------------------------------
def _iter_rows(
    posts: list[dict[str, Any]],
    node_set: list[str],
    state: dict,
    stats: dict[str, int],
    check_active: Callable[[], None] | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield one row per current post, then a tombstone for every member that is gone.

    The feed is read completely before the first row, and ``posts`` is already sorted. A
    previous member the feed no longer contains was deleted, archived or moved out of the
    feed; all three are forgotten the same way. ``state`` is written after the last row.
    """
    present = set()
    for post in posts:
        if check_active is not None:
            check_active()  # outside any try: a revoked connection is not a failed post
        row: dict[str, Any] = {
            "id": post["id"],
            "title": post["title"],
            "content": post["content"],
            "url": post["url"],
            "pubDate": post["pub_date"] or None,
            "_deleted": False,
            NODE_SET_COLUMN: node_set,
        }
        present.add(post["id"])
        yield row
        # After the yield: a row that check_active stopped before it was published is not counted.
        stats["synced"] += 1

    previous = set(state.get("members", []))
    for post_id in sorted(previous - present):
        yield {"id": post_id, "_deleted": True}
        stats["deleted"] += 1

    state.update(v=1, members=sorted(present))
    logger.info(
        "Substack: %d post(s) synced, %d forgotten.",
        stats["synced"],
        stats["deleted"],
    )


# ---------------------------------------------------------------------------
# Public factory
# ---------------------------------------------------------------------------
def substack_source(
    *,
    publication: str,
    resource_name: str | None = None,
    fetch: Callable[[str], bytes] | None = None,
    check_active: Callable[[], None] | None = None,
):
    """Return a ``dlt`` resource that yields a Substack publication's posts for ``remember``.

    Hand the result to ``cognee.remember(...)`` with ``write_disposition="merge"`` and
    ``primary_key="id"``. A run reads the whole feed; a post whose content did not change
    costs no extraction, and a post the feed no longer contains is forgotten.

    Args:
        publication: The publication's Substack slug or URL, e.g. ``"example"``,
            ``"https://example.substack.com"`` or a full feed URL. This names the feed and
            tags every row's node set (``substack:<publication>``).
        resource_name: Names the staging table and the sync state. The default is derived from
            the publication slug, so it is stable across runs; pass a name to pin it. Two
            publications in one dataset need different names.
        fetch: Optional callable ``fetch(url) -> bytes`` that replaces the default standard-library
            fetch, mainly an injection point for tests and hosts.
        check_active: Optional host authorization checkpoint, called before each post row is
            published.

    Returns:
        A ``dlt`` resource configured with ``primary_key="id"``,
        ``write_disposition="merge"``, a ``_deleted`` hard-delete column and a per-row node set.
    """
    import dlt

    dlt_utils.require_document_sync_version(2, provider="Substack", feature="reads per-row node sets")
    url = _feed_url(publication)
    if resource_name is None:
        slug = _slug_from_url(url)
        resource_name = f"substack_{slug}"
    elif not isinstance(resource_name, str) or not resource_name.strip():
        raise ValueError("resource_name must be a non-empty string.")
    node_set = [f"substack:{_slug_from_url(url)}"]
    fetcher = fetch if fetch is not None else _fetch_default
    stats: dict[str, int] = {}

    @dlt.resource(
        name=resource_name,
        primary_key="id",
        write_disposition="merge",
        columns={"_deleted": {"data_type": "bool", "hard_delete": True}},
    )
    def substack_posts():
        stats.update(synced=0, deleted=0)
        data = fetcher(url)
        posts = parse_feed(data, _slug_from_url(url))
        rows = _iter_rows(posts, node_set, dlt.current.resource_state(), stats, check_active)
        yield from dlt_utils.guarded_rows(rows, check_active)

    resource = substack_posts()
    setattr(resource, DOCUMENT_SOURCE_ATTR, "substack")
    setattr(resource, dlt_utils.PIPELINE_SCOPE_ATTR, resource_name)
    resource.cognee_sync_stats = stats
    return resource
