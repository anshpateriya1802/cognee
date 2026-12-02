"""Substack settings: none.

cognee has no ``SUBSTACK_*`` settings and no settings class for this provider.
Substack is a public RSS feed: the feed URL is a parameter of
:func:`cognee_connector_substack.source.substack_source` (``feed_url=``, or
``publication=`` to build it), there is no account and no token, and nothing is
read from the environment. So this package defines no
:class:`cognee_connectors_core.settings.ConnectorSettings` subclass and reads no
environment variable. The module keeps the package in the shape every connector
has; the README documents the source factory's parameters in its place.
"""

__all__: list[str] = []
