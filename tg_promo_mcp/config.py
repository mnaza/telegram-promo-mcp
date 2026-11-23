from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Config:
    api_id: int
    api_hash: str
    state_dir: Path

    @property
    def session_path(self) -> Path:
        return self.state_dir / "user"

    @property
    def db_path(self) -> Path:
        return self.state_dir / "publishing.sqlite3"


def load_config() -> Config:
    api_id = os.environ.get("TG_API_ID", "")
    api_hash = os.environ.get("TG_API_HASH", "")
    if not api_id.isdecimal() or not api_hash:
        raise ValueError("Set TG_API_ID and TG_API_HASH from my.telegram.org first")
    state_dir = Path(
        os.environ.get("TG_STATE_DIR", "~/.local/share/tg-promo-mcp")
    ).expanduser()
    if state_dir.is_symlink():
        raise ValueError("TG_STATE_DIR must not be a symlink")
    state_dir = state_dir.resolve()
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(state_dir, 0o700)
    return Config(int(api_id), api_hash, state_dir)
