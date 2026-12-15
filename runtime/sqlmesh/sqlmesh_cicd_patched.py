#!/usr/bin/env python3
"""SQLMesh CI/CD bot with the Spark/Iceberg compat patch.

The official `sqlmesh_cicd` entry point imports the Spark adapter too; use this
wrapper in CI when the bot's gateway is Spark. `apply()` is a no-op on a fixed
upstream version.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from sqlmesh_spark_compat import apply  # noqa: E402
from sqlmesh.cicd.bot import bot  # noqa: E402

if __name__ == "__main__":
    apply()
    sys.exit(bot())
