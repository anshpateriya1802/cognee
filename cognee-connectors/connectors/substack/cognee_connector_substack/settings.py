"""Substack settings: none.

cognee has no ``SUBSTACK_*`` settings and no settings class for this provider. A Substack
publication is read from its public RSS feed, which needs no account and no token; the feed
is a parameter of :func:`cognee_connector_substack.source.substack_source` (``publication=``,
or a pre-built ``fetch=`` from the test/example surface) and nothing is ever read from the
environment, so this package defines no :class:`cognee_connectors_core.settings.ConnectorSettings`
subclass and reads no environment variable. The module keeps the package in the shape every
connector has; the README documents the source factory's parameters in its place.
"""

__all__: list[str] = []
