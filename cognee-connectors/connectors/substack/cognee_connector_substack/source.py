"""Substack connector for cognee: a ``dlt`` source that syncs a publication's RSS feed.

Substack publishes an RSS feed at ``https://<publication>.substack.com/feed``
(the JSON API ``/api/v1/posts`` is not used here; the feed is public and needs
no auth). The feed has no delete events: an unpublished post simply disappears
from it, so this source is a **full-snapshot** sync, the same shape as the
Obsidian and Notion connectors. Every run fetches the whole feed again, emits a
row per post that is new or changed since the last run, and tombstones posts
that are no longer in the feed — forget-on-delete for free through cognee's
existing ``orphan_cleanup``.

::

    import cognee
    from cognee_connector_substack import substack_source

    await cognee.remember(
        substack_source(feed_url="https://example.substack.com/feed"),
        dataset_name="my_publication",
        primary_key="id",
        write_disposition="merge",
        max_rows_per_table=0,
    )

Only the RSS feed is read (no account, no token, no OAuth). A post's
``content:encoded`` is HTML; it is converted to readable Markdown-ish text.
Substack truncates ``content:encoded`` for paywalled / subscriber-only posts
(an unpublished or gated post keeps only its teaser), so such posts are flagged
with ``is_partial=True`` instead of silently ingesting clipped text as if it
were complete.
"""

import base64
import hashlib
import html as html_module
import logging
import re
import urllib.request
from collections.abc import Callable, Iterator
from html.parser import HTMLParser
from typing import Any
from urllib.parse import urlparse
from xml.etree import ElementTree

from cognee_connectors_core import dlt_conventions as dlt_utils
from cognee_connectors_core.dlt_conventions import (
    DOCUMENT_SOURCE_ATTR,
    NODE_SET_COLUMN,
    PIPELINE_SCOPE_ATTR,
)

logger = logging.getLogger(__name__)

# The RSS 1.0 content module namespace, where <content:encoded> lives.
_CONTENT_NS = "{http://purl.org/rss/1.0/modules/content/}"
# Fallback tags some Substack/self-hosted feeds use for the body.
_BODY_TAGS = (_CONTENT_NS + "encoded", "description", "summary")

# Phrases that mark a Substack post as gated: the feed keeps only a teaser for
# paywalled / subscriber-only posts. Matched case-insensitively on the cleaned
# text. Deliberately narrow so a normal post footer does not get flagged.
_PAYWALL_MARKERS = (
    "this post is for paid subscribers",
    "for paid subscribers",
    "paid subscribers only",
    "subscribe to continue reading",
    "to continue reading this post",
)


class SubstackSourceError(RuntimeError):
    """Base error for the connector. Messages carry no secrets and no raw post text."""


class SubstackFeedError(SubstackSourceError):
    """The feed could not be fetched or parsed, so the sync must not forget anything."""


# ---------------------------------------------------------------------------
# HTML -> text (Markdown-ish) rendering
# ---------------------------------------------------------------------------
class _TextExtractor(HTMLParser):
    """Collect readable text from a post's HTML, with light Markdown markers."""

    _BLOCK_START = {"p", "div", "br", "li", "h1", "h2", "h3", "h4", "blockquote", "pre", "tr"}
    _BLOCK_END = {"p", "div", "br", "li", "h1", "h2", "h3", "h4", "blockquote", "pre"}
    _SKIP = {"script", "style"}
    _HEADING = {"h1": "# ", "h2": "## ", "h3": "### ", "h4": "#### "}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []
        self._href: str | None = None
        self._skip_depth = 0
        self._in_pre = False

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag in self._SKIP:
            self._skip_depth += 1
        if self._skip_depth:
            return
        if tag in self._BLOCK_START:
            self._parts.append("\n")
        if tag in self._HEADING:
            self._parts.append(self._HEADING[tag])
        elif tag == "li":
            self._parts.append("- ")
        elif tag == "blockquote":
            self._parts.append("> ")
        elif tag == "a":
            self._href = dict(attrs).get("href")
        elif tag == "code":
            self._parts.append("`")
        elif tag in ("strong", "b"):
            self._parts.append("**")
        elif tag in ("em", "i"):
            self._parts.append("*")
        elif tag == "pre":
            self._in_pre = True

    def handle_endtag(self, tag: str) -> None:
        if tag in self._SKIP and self._skip_depth:
            self._skip_depth -= 1
            return
        if self._skip_depth:
            return
        if tag == "a":
            href = self._href or ""
            self._href = None
            if href:
                self._parts.append(f" ({href})")
        elif tag in ("strong", "b"):
            self._parts.append("**")
        elif tag in ("em", "i"):
            self._parts.append("*")
        elif tag == "code":
            self._parts.append("`")
        elif tag == "pre":
            self._in_pre = False
        if tag in self._BLOCK_END:
            self._parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self._skip_depth:
            self._parts.append(data)


def _clean_html(fragment: str) -> str:
    """Convert a post's HTML body to readable plain text."""
    if not fragment:
        return ""
    extractor = _TextExtractor()
    try:
        extractor.feed(fragment)
        extractor.close()
    except Exception:  # noqa: BLE001 - malformed HTML must never fail the whole sync
        logger.warning("Substack: could not parse a post's HTML, storing it as text.")
        # Strip tags crudely rather than dropping the post.
        text = re.sub(r"<[^>]+>", " ", fragment)
        return html_module.unescape(re.sub(r"\s+", " ", text)).strip()
    text = "".join(extractor._parts)
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _is_partial(text: str) -> bool:
    """True when the post is paywalled/truncated — the feed kept only a teaser."""
    lowered = text.lower()
    return any(marker in lowered for marker in _PAYWALL_MARKERS)


# ---------------------------------------------------------------------------
# Feed fetching and parsing
# ---------------------------------------------------------------------------
def _resolve_feed_url(feed_url: str | None, publication: str | None) -> str:
    """The feed URL, from ``feed_url`` or built from a publication slug."""
    if feed_url:
        if not isinstance(feed_url, str) or not feed_url.strip():
            raise ValueError("feed_url must be a non-empty string.")
        return feed_url.strip()
    if publication:
        if (
            not isinstance(publication, str)
            or not publication.strip()
            or any(char in publication for char in "/?#")
        ):
            raise ValueError("publication must be the publication's slug, like 'example'.")
        return f"https://{publication.strip()}.substack.com/feed"
    raise ValueError("substack_source requires feed_url or publication.")


def _publication_slug(feed_url: str) -> str:
    """A stable, lowercase label for the publication, from the feed's host."""
    host = (urlparse(feed_url).hostname or "").lower()
    if host.endswith(".substack.com"):
        return host[: -len(".substack.com")] or host
    # A self-hosted feed or a custom domain: strip the port and leading www.
    host = host.removeprefix("www.")
    return host.partition(".")[0] or host or "publication"


_SLUG_SAFE = re.compile(r"[^a-z0-9_]")


def _slugify(slug: str) -> str:
    slug = _SLUG_SAFE.sub("_", slug.lower()).strip("_")
    return slug or "publication"


def _fetch_feed(feed_url: str, fetch: Callable[[str], bytes | str] | None) -> bytes:
    """Return the raw feed bytes. ``fetch`` is an injection point for tests."""
    try:
        if fetch is not None:
            raw = fetch(feed_url)
            return raw.encode("utf-8") if isinstance(raw, str) else raw
        request = urllib.request.Request(feed_url, headers={"User-Agent": "cognee-substack"})
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.read()
    except SubstackFeedError:
        raise
    except Exception as error:
        raise SubstackFeedError(
            f"Could not fetch the Substack feed ({type(error).__name__}); "
            "nothing was synced and nothing was forgotten."
        ) from error


def _parse_feed(raw: bytes) -> list[dict[str, str]]:
    """Parse an RSS 2.0 feed into a list of post dictionaries.

    Each post carries ``id`` (a stable URL), ``url``, ``title``, ``pubDate``
    and ``content_html``. A malformed feed raises ``SubstackFeedError`` so the
    sync never forgets anything on a parsing failure.
    """
    try:
        root = ElementTree.fromstring(raw)
    except ElementTree.ParseError as error:
        raise SubstackFeedError(
            "The Substack feed is not valid XML; nothing was synced and nothing was forgotten."
        ) from error

    channel = root.find("channel")
    items = list(channel.findall("item") if channel is not None else [])
    posts: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in items:
        title = _element_text(item, "title")
        link = _element_text(item, "link")
        guid = _element_text(item, "guid")
        post_id = _pick_id(guid, link)
        if not post_id:
            logger.warning("Substack: skipping a feed item with no id or link.")
            continue
        body = ""
        for tag in _BODY_TAGS:
            body = _element_text(item, tag)
            if body:
                break
        if post_id in seen:
            continue
        seen.add(post_id)
        posts.append(
            {
                "id": post_id,
                "url": link or post_id,
                "title": title or post_id,
                "pubDate": _element_text(item, "pubDate"),
                "content_html": body,
            }
        )
    return posts


def _element_text(parent, tag: str) -> str:
    element = parent.find(tag)
    if element is None:
        return ""
    return " ".join((element.text or "").split())


def _pick_id(guid: str, link: str) -> str:
    """A stable id for a post: an absolute guid, else the link."""
    candidate = guid or link
    if not candidate:
        return ""
    parsed = urlparse(candidate)
    if parsed.scheme in ("http", "https") and parsed.netloc:
        return candidate
    return link


# ---------------------------------------------------------------------------
# Row building
# ---------------------------------------------------------------------------
def _post_row(post: dict[str, str], publication: str) -> dict[str, Any]:
    content = _clean_html(post["content_html"])
    row: dict[str, Any] = {
        "id": post["id"],
        "url": post["url"],
        "title": post["title"],
        "content": content,
        "pubDate": post["pubDate"],
        "is_partial": _is_partial(content),
        "_deleted": False,
    }
    if publication:
        row[NODE_SET_COLUMN] = [f"substack:{publication}"]
    return row


def _post_seen(post: dict[str, str]) -> dict[str, Any]:
    """What identifies a post's content for the incremental check."""
    return {
        "pubDate": post["pubDate"],
        "hash": base64.b64encode(hashlib.sha256(post["content_html"].encode()).digest()).decode(),
    }


# ---------------------------------------------------------------------------
# Walk (pure given a fetch + state, unit-testable without dlt)
# ---------------------------------------------------------------------------
def _iter_rows(
    feed_url: str,
    fetch: Callable[[str], bytes | str],
    state: dict,
    stats: dict[str, int],
    check_active: Callable[[], None] | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield one row per new/changed post, then a tombstone per post that is gone.

    The feed is fetched and parsed *before* the first row, so a transient fetch
    or parse error aborts the whole run before any row or tombstone is emitted
    and leaves ``state`` alone — a partial feed can never look like a mass
    deletion. Posts that are still present but unchanged are skipped, so a
    quiet sync re-extracts nothing.
    """
    raw = _fetch_feed(feed_url, fetch)
    posts = _parse_feed(raw)
    previous = state.get("posts", {})
    present: dict[str, dict[str, Any]] = {}
    publication = _slugify(_publication_slug(feed_url))

    for post in posts:
        if check_active is not None:
            check_active()
        post_id = post["id"]
        seen = _post_seen(post)
        present[post_id] = seen
        if previous.get(post_id) == seen:
            stats["unchanged"] += 1
            continue
        stats["synced"] += 1
        yield _post_row(post, publication)

    for post_id in sorted(set(previous) - set(present)):
        if check_active is not None:
            check_active()
        stats["deleted"] += 1
        yield {"id": post_id, "_deleted": True}

    state["posts"] = present
    logger.info(
        "Substack: %d post(s) synced, %d unchanged, %d deleted.",
        stats["synced"],
        stats["unchanged"],
        stats["deleted"],
    )


# ---------------------------------------------------------------------------
# Public factory
# ---------------------------------------------------------------------------
def substack_source(
    *,
    feed_url: str | None = None,
    publication: str | None = None,
    resource_name: str | None = None,
    fetch: Callable[[str], bytes | str] | None = None,
    check_active: Callable[[], None] | None = None,
):
    """Return a ``dlt`` resource yielding one row per post of a Substack feed.

    Hand the result to ``cognee.remember(...)`` with ``write_disposition="merge"``
    and ``primary_key="id"``. Every run fetches the whole feed; a post whose
    content did not change is skipped, and a post that disappeared from the feed
    is tombstoned so cognee forgets it.

    Args:
        feed_url: The publication's RSS feed URL, e.g.
            ``https://example.substack.com/feed``. Required unless ``publication``
            is given.
        publication: A Substack publication slug (``example`` for
            ``example.substack.com``). ``feed_url`` is built from it.
        resource_name: Names the staging table and the sync state. The default
            is derived from the feed URL, so changing the feed starts the source
            over. Two feeds in one dataset need different names.
        fetch: Test injection point; a callable ``fetch(feed_url) -> bytes``.
            When omitted the feed is fetched over HTTPS with ``urllib``.
        check_active: Host authorization checkpoint, called before each post is
            processed and before each row is published.
    """
    import dlt

    dlt_utils.require_document_sync_version(
        3, provider="Substack", feature="reads per-row node sets"
    )
    resolved_feed_url = _resolve_feed_url(feed_url, publication)
    if resource_name is None:
        resource_name = "substack_" + hashlib.sha256(resolved_feed_url.encode()).hexdigest()[:12]
    elif not isinstance(resource_name, str) or not resource_name.strip():
        raise ValueError("resource_name must be a non-empty string.")
    stats: dict[str, int] = {}

    @dlt.resource(
        name=resource_name,
        primary_key="id",
        write_disposition="merge",
        columns={"_deleted": {"data_type": "bool", "hard_delete": True}},
    )
    def substack_posts():
        stats.update(synced=0, deleted=0, unchanged=0)
        rows = _iter_rows(
            resolved_feed_url, fetch, dlt.current.resource_state(), stats, check_active
        )
        yield from dlt_utils.guarded_rows(rows, check_active)

    resource = substack_posts()
    setattr(resource, DOCUMENT_SOURCE_ATTR, "substack")
    setattr(resource, PIPELINE_SCOPE_ATTR, resource_name)
    resource.cognee_sync_stats = stats
    return resource
