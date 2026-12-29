"""Record the starter answers on the public Ask page (D084).

Sends the starter questions to this project's own app on this computer. That calls the
model, so it costs money each time.
"""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from urllib.request import Request, urlopen
from uuid import uuid4

from ai_agent.agent_service.contracts import ANSWER_FIELDS

PUBLIC = Path(__file__).resolve().parent / "public"

# The starter questions on the local Ask page. A test keeps the two lists the same.
QUESTIONS = {
    "caps": (
        "Largest market caps",
        "Which five coins have the largest market cap in the latest snapshot?",
    ),
    "bitcoin": (
        "Bitcoin over 14 days",
        "How did Bitcoin’s daily price change over the last 14 days of data?",
    ),
    "ranks": (
        "Rank changes",
        "Which coins moved up the most in market cap rank compared with 30 days ago?",
    ),
    "stablecoins": (
        "Stablecoin share",
        "How has the stablecoin share of the market changed over the last 60 days?",
    ),
    "compare": (
        "Ethereum vs Bitcoin",
        "How did Ethereum compare with Bitcoin over 60 days?",
    ),
    "drops": (
        "Biggest drops",
        "What were the five sharpest one-day drops in the last 60 days?",
    ),
}
# The page opens without these until a good answer is recorded.
OPTIONAL = {"compare", "drops", "stablecoins"}


def call(port, path, body):
    request = Request(f"http://127.0.0.1:{port}{path}")
    request.data = json.dumps(body).encode()
    request.add_header("Content-Type", "application/json")
    with urlopen(request, timeout=150) as response:
        return json.load(response)


def record_answer(ask, label, question):
    """ask(question) returns one response envelope."""
    started = perf_counter()
    data = ask(question)
    seconds = round(perf_counter() - started, 1)
    if not data.get("answer"):
        raise ValueError(f"No answer to keep: {data.get('refusal_reason')}")
    return {
        "label": label,
        "question": question,
        "recorded": datetime.now(UTC).date().isoformat(),
        "seconds": seconds,
        "data": {field: data[field] for field in ANSWER_FIELDS},
    }


def save(name, data):
    path = PUBLIC / name
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    path.write_text(text + "\n", encoding="utf-8", newline="\n")
    print(f"Saved {path} ({path.stat().st_size // 1024} KB)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8010)
    parser.add_argument("--only", choices=QUESTIONS, help="record one question again")
    args = parser.parse_args()

    def ask(question):
        body = {
            "question": question,
            "profile": "fast",
            "request_id": f"public-{uuid4().hex[:12]}",
        }
        return call(args.port, "/v1/questions", body)

    path = PUBLIC / "ask-recordings.json"
    saved = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    for key in [args.only] if args.only else QUESTIONS:
        saved[key] = record_answer(ask, *QUESTIONS[key])
        # Save after each one, so a later failure doesn't lose an answer already paid for.
        save(path.name, saved)


if __name__ == "__main__":
    main()
