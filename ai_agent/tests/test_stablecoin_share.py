"""Ask can answer what share of the tracked coins is stablecoins (D094)."""

import re
from pathlib import Path

from ai_agent.agent_service.grounding import verified_summary
from ai_agent.agent_service.prompts import STABLECOIN_IDS, SYSTEM_PROMPT

UI = Path(__file__).resolve().parents[1] / "agent_service" / "ui"
COLUMNS = ("snapshot_date", "stablecoin_share_pct")


def test_ask_and_market_label_the_same_stablecoins():
    script = (UI / "market-data.js").read_text(encoding="utf-8")
    listed = re.search(r"stableIds = new Set\(\[(.*?)\]\)", script, re.S).group(1)
    assert set(STABLECOIN_IDS) == set(re.findall(r'"([^"]+)"', listed))


def test_every_stage_sees_the_list():
    assert all(coin_id in SYSTEM_PROMPT for coin_id in STABLECOIN_IDS)


def test_share_over_time_names_both_ends_and_the_extremes():
    rows = [
        ("2026-10-28", 10.5),
        ("2026-10-27", 10.2969),
        ("2026-10-29", 9.9994),
        ("2026-10-30", 14.855),
    ]
    assert verified_summary(COLUMNS, rows, False) == (
        "Stablecoins went from 10.30% of the tracked coins' market cap on 2026-10-27 to "
        "14.86% on 2026-10-30. The highest was 14.86% on 2026-10-30 and the lowest was "
        "10.00% on 2026-10-29. Coins entering or leaving the tracked list also move this share."
    )


def test_an_unchanged_share_has_no_extremes():
    rows = [("2026-10-27", 10), ("2026-10-28", 10)]
    assert verified_summary(COLUMNS, rows, False).startswith(
        "Stablecoins were 10% of the tracked coins' market cap on both 2026-10-27 and 2026-10-28."
    )


def test_doubtful_shares_fall_back_to_the_generic_sentence():
    for rows in (
        [("2026-10-27", 10), ("2026-10-27", 11)],
        [("2026-10-27", 10), ("2026-10-28", None)],
        [("2026-10-27", 10), ("2026-10-28", 101)],
        [("soon", 10), ("2026-10-28", 11)],
    ):
        assert "tracked coins" not in verified_summary(COLUMNS, rows, False)
