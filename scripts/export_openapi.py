"""把 OpenAPI 契约导出到 docs/openapi.json（不联网）。"""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.main import create_app  # noqa: E402


def main() -> None:
    out = Path(__file__).resolve().parent.parent / "docs" / "openapi.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        app = create_app(str(Path(tmp) / "openapi.db"))
        out.write_text(json.dumps(app.openapi(), ensure_ascii=False, indent=2), "utf-8")
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
