"""Synthetic-only PostgreSQL appointment admission and receipt demo.

This package is intentionally separate from :mod:`foundry_lost_receipt_demo`.
It accepts only literal loopback HTTP destinations and contains no vendor
connector, patient data path, or JSON-file state backend.
"""

__all__ = ["__version__"]
__version__ = "0.1.0"
