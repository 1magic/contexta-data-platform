#!/usr/bin/env python3
"""SQLMesh CLI with the Spark/Iceberg compat patch.

Use this instead of the raw `sqlmesh` binary until upstream no longer matches
the 0.236.x bug. `apply()` auto-detects and no-ops on a fixed version.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from sqlmesh_spark_compat import apply  # noqa: E402
from sqlmesh.cli.main import cli  # noqa: E402

if __name__ == "__main__":
    apply()
    sys.exit(cli())
