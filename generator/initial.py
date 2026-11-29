"""Run initial generation locally from the project root."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from warehouse_generator.cli import main

if __name__ == "__main__":
    sys.exit(main())
