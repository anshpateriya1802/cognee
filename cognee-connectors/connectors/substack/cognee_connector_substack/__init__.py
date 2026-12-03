"""Substack connector for cognee.

Exports the contract object (``CONNECTOR``) and the DLT source factory
(``substack_source``). This module imports no host: cognee is needed only by
:mod:`cognee_connector_substack.cognee_host`, which is installed with the ``cognee``
extra and which nothing here imports.
"""

from cognee_connector_substack.connector import CONNECTOR
from cognee_connector_substack.source import substack_source

__all__ = ["CONNECTOR", "substack_source"]
