"""Pytest bootstrap for the src-layout project when the package is not installed.

The documented verification command sets ``PYTHONPATH=src``; this conftest makes
``pytest`` work from the repository root without an editable install as well.
It is a no-op when ``charging_rec_feats`` is already importable (e.g. after
``pip install -e .`` via scripts/solo-dev.sh).
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
