"""
conftest.py — pytest root configuration
========================================
Ensures the project root is on sys.path so that ``src`` and ``config``
packages are importable without installing the package.
"""

import sys
from pathlib import Path

# Add project root to path for all tests
sys.path.insert(0, str(Path(__file__).resolve().parent))
