"""Shared pytest setup: make the project's modules importable without packaging them."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "streaming"), str(ROOT / "producers")]
