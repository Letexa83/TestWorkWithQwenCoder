"""Точка входа сервиса: python -m app.run [--host ... --port ...]"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

import uvicorn

from .main import create_app


def main() -> None:
    ap = argparse.ArgumentParser(description="AI Gateway Service (LM Studio queue)")
    ap.add_argument("--host", default=os.environ.get("AIGW_HOST", "0.0.0.0"))
    ap.add_argument("--port", type=int,
                    default=int(os.environ.get("AIGW_PORT", "8000")))
    ap.add_argument("--data-dir",
                    default=os.environ.get("AIGW_DATA_DIR",
                                           str(Path.home() / ".aigw")))
    args = ap.parse_args()

    data_dir = Path(args.data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    app = create_app(data_dir=data_dir)

    print(f"[aigw] Сервис: http://{args.host}:{args.port}  (админ-UI: /)")
    print(f"[aigw] Данные: {data_dir.resolve()}")
    print(f"[aigw] Swagger: http://127.0.0.1:{args.port}/docs")
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
