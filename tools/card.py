"""Credential card: the F1_* keys `uv run deploy --lab agentic-pit-decisions` writes in quickstart-streamhouse.

Copy tmp/agentic-pit-decisions-card.env from that checkout to ./card.env (gitignored), or set TRAIN_CARD.
"""

import os
from pathlib import Path

from dotenv import dotenv_values


def load_card(path: str | None = None) -> dict[str, str]:
    card = Path(path or os.environ.get("TRAIN_CARD") or "card.env")
    if not card.exists():
        raise SystemExit(f"No credential card at {card}. See README → Setup.")
    return {k: v or "" for k, v in dotenv_values(card, encoding="utf-8").items()}
