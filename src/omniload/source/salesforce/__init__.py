"""Public Salesforce source exports for direct use and upstream tests."""

from .adapter import salesforce_source, salesforce_table
from .settings import SOURCE_SOBJECTS

__all__ = ["SOURCE_SOBJECTS", "salesforce_source", "salesforce_table"]
