"""Plugs the Substack connector into a cognee server (cognee >= 1.6.5).

Substack is a local feed provider: there is no account, no token, no OAuth flow and no
cognee adapter to register (nothing is authorized, so a server has nothing to store or
sync on the user's behalf). ``register()`` is therefore a no-op and ``routers()`` is
empty, exactly as for Obsidian. The package declares no ``cognee.integrations`` entry
point. Everything under ``cognee_host/`` may import cognee; the package ``__init__``
never imports this subpackage.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fastapi import APIRouter


def register() -> None:
    """Register this provider with cognee's integration registry.

    A no-op: Substack has no host adapter to register.
    """


def routers() -> list[tuple[APIRouter, str, list[str]]]:
    """Routers this provider mounts on a cognee server, as (router, prefix, tags)."""
    return []
