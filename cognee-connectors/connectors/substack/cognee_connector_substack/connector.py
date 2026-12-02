"""The Substack connector on the shared contract: ``CONNECTOR``.

Substack is a local-ish provider: a publication's posts are read from its public RSS feed,
which needs no account, no token, no OAuth flow and no webhook. There is no host adapter in
cognee (the feed is a public URL, so a host has no credential to hold), and the connector is
SDK only. So the descriptor is a local one (``auth="local"``): the OAuth members of
``DescriptorConnector`` raise ``NotImplementedError``, ``refresh`` returns ``None``, and what
works is what a host and the catalog need: the provider's name, a connection's dataset
(``substack_<publication>``, from whatever slug a host stores for a publication) and
``sync_scope``, which passes the publications a host names through as the scope's items with
no credential (a feed needs none, so the ``tokens`` a host hands over are empty). It does not
enumerate a publication: the source reads its feed, one ``resource_name`` per publication, so
a host builds the source itself (``substack_source(publication=...)``). Nothing in this module
imports cognee.
"""

from cognee_connectors_core.descriptor import ConnectorDescriptor
from cognee_connectors_core.oauth2 import DescriptorConnector

DESCRIPTOR = ConnectorDescriptor(
    provider="substack",
    display_name="Substack",
    auth="local",
    # No webhooks: a publication has no change feed, and the source reads the whole feed on
    # every run. No poll interval either: a sync runs when its caller runs it, as in cognee.
)

# No settings object: the publication is a parameter of the source factory and nothing is read
# from the environment (settings.py). The default HTTP client is never used: the OAuth members,
# the only ones that would call a provider, refuse before any request, and a public feed has
# no API.
CONNECTOR = DescriptorConnector(DESCRIPTOR)
