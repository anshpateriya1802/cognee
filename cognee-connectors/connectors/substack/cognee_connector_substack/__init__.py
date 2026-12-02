"""Substack connector for cognee.

Exports the contract object (``CONNECTOR``) and the DLT source factory (``substack_source``),
the name ``cognee.tasks.ingestion.connectors`` exported. This module imports no host and no
third-party library: cognee is needed only by :mod:`cognee_connector_substack.cognee_host`,
which is installed with the ``cognee`` extra, and a Substack publication feed is fetched and
parsed with the standard library when a source is built and run.
"""

from cognee_connector_substack.connector import CONNECTOR
from cognee_connector_substack.source import substack_source

__all__ = ["CONNECTOR", "substack_source"]
