"""本地开发 API 入口（支持 Windows 的 psycopg 异步模式）。"""
import uvicorn

from app.config import get_settings
from app.utils.asyncio_runner import run_async


def main() -> None:
    settings = get_settings()
    server = uvicorn.Server(uvicorn.Config("app.main:app", host=settings.host, port=settings.port))
    run_async(server.serve())


if __name__ == "__main__":
    main()
