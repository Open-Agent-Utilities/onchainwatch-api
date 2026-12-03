"""One OnChain Watch systemd timer tick."""

import json
import os
from pathlib import Path

from _shared_mirror import scheduled_watch


if __name__ == "__main__":
    db = Path(os.environ["OCW_DB_PATH"])
    print(json.dumps(scheduled_watch.run(db)))
