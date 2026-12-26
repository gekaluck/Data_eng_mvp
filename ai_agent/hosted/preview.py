"""Try the public site on this computer, against a local copy of a Gold export.

    python -m ai_agent.hosted.preview --gold ai_agent/runtime/local/gold-export --fake-answers

With --fake-answers nothing reaches the model. A question containing "refuse", "fail",
"down" or "limit" shows that state, and any other question shows a recorded answer.
Without it, each question costs money.
"""

import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from ai_agent.agent_service.provider import AnthropicStructuredLlm
from ai_agent.hosted.gold_store import GoldStore, folder_reader
from ai_agent.hosted.service import FAILED, UNAVAILABLE, create_hosted_app
from ai_agent.public_demo import PUBLIC, build


def create_preview(
    gold: Path, site: Path, *, fake_answers: bool, delay: float = 2
) -> FastAPI:
    static = build(site) / "public"
    store = GoldStore(folder_reader(gold))
    app = create_hosted_app(store, AnthropicStructuredLlm.from_env)
    if fake_answers:
        recordings = json.loads(
            (PUBLIC / "ask-recordings.json").read_text(encoding="utf-8")
        )

        async def fake(request: Request) -> Any:
            question = (await request.json())["question"].lower()
            await asyncio.sleep(delay)
            as_of = store.current().latest_date
            if "limit" in question:
                return HTMLResponse("<h1>Too many requests</h1>", status_code=429)
            if "refuse" in question:
                reason = "The data covers prices, market caps, volume and ranks only."
                return {"outcome": "declined", "data_as_of": as_of, "reason": reason}
            if "fail" in question:
                return {"outcome": "failed", "message": FAILED}
            if "down" in question:
                return {"outcome": "unavailable", "message": UNAVAILABLE}
            answer = recordings["caps"]["data"]
            return {"outcome": "answered", "data_as_of": as_of, "answer": answer}

        app.add_api_route("/v1/questions", fake, methods=["POST"], response_model=None)
        # First match wins, so the stand-in goes ahead of the real route.
        app.router.routes.insert(0, app.router.routes.pop())
    app.mount("/", StaticFiles(directory=static, html=True))
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--gold", type=Path, required=True)
    parser.add_argument("--fake-answers", action="store_true")
    parser.add_argument("--port", type=int, default=8020)
    args = parser.parse_args()
    import uvicorn

    with TemporaryDirectory() as temporary:
        app = create_preview(
            args.gold, Path(temporary) / "site", fake_answers=args.fake_answers
        )
        uvicorn.run(app, host="127.0.0.1", port=args.port)


if __name__ == "__main__":
    main()
