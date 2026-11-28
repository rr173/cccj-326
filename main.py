"""开发启动入口：python main.py 或 uvicorn app.main:app --reload。

生产值班只需要本进程与本地 SQLite；不会向外部发起任何网络请求。
"""
from __future__ import annotations

import os

import uvicorn

if __name__ == "__main__":
    uvicorn.run(
        "app.main:app",
        host=os.environ.get("COORDINATOR_HOST", "127.0.0.1"),
        port=int(os.environ.get("COORDINATOR_PORT", "8000")),
        reload=bool(os.environ.get("COORDINATOR_RELOAD")),
    )
