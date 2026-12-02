"""Substack connector for cognee.

Exports the contract object (``CONNECTOR``) and the DLT source factory
(``substack_source``). This module imports no host and no library beyond the
contract: cognee is needed only by the cognee that runs the sync, and ``dlt``
is loaded when a source is built.
"""

from cognee_connector_substack.connector import CONNECTOR
from cognee_connector_substack.source import substack_source

__all__ = ["CONNECTOR", "substack_source"]
