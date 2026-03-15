#!/usr/bin/env python
"""Run the Phase 6 Gradio demo app."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from gradio_app.app import launch  # noqa: E402


if __name__ == "__main__":
    launch()
