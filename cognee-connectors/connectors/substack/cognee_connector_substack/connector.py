"""The Substack connector on the shared contract: ``CONNECTOR``.

Substack is a public RSS feed: there is no account, no token, no OAuth flow, no
webhook and nothing for a cognee server to hold credentials for. So the
descriptor is a local one (``auth="local"``), like Obsidian: the OAuth members
of ``DescriptorConnector`` raise ``NotImplementedError``, ``refresh`` returns
``None``, and what works is what a host and the catalog need — the provider's
name, a connection's dataset (``substack_<account id>``, from whatever id a host
stores for a publication) and ``sync_scope``, which passes the feed URLs a host
names through as the scope's items with no credential. Nothing in this module
imports cognee.
"""

from cognee_connectors_core.descriptor import ConnectorDescriptor
from cognee_connectors_core.oauth2 import DescriptorConnector

DESCRIPTOR = ConnectorDescriptor(
    provider="substack",
    display_name="Substack",
    auth="local",
    # No webhooks and no poll interval: the source fetches the feed on every run,
    # when its caller runs it, as in cognee.
)

# No settings object: the feed URL is a parameter of the source factory and
# nothing is read from the environment (settings.py). The default HTTP client
# is never used: the OAuth members, the only ones that would call a provider,
# refuse before any request, and a feed is fetched with urllib by the source.
CONNECTOR = DescriptorConnector(DESCRIPTOR)

__all__ = ["CONNECTOR", "DESCRIPTOR"]
