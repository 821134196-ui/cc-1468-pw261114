#!/usr/bin/env bash
# 运行全部单元/集成测试（仅依赖 Python 标准库）。
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="$(pwd)/src${PYTHONPATH:+:$PYTHONPATH}"
python3 -m unittest discover -s tests -p 'test_*.py' -v "$@"
