"""让 tests 能 `import ingest`。

pytest 从哪个目录跑都行：这里按文件位置把 data-model 根塞进 sys.path，
不依赖 cwd 或 PYTHONPATH。
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
