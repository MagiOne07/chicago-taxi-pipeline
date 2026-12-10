"""Landing-zone writer and bronze loader.

Bronze keeps the API payload untouched (JSON lines, gzip), partitioned by `period`:
    <lake>/bronze/<dataset>/period=YYYY-MM/part-00000.jsonl.gz
    <lake>/bronze/<dataset>/period=YYYY-MM/_manifest.json
Re-running a period replaces its partition, so ingestion is idempotent.
"""
import gzip
import json
import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path

from taxi_pipeline.config import lake_path

log = logging.getLogger(__name__)


def write_landing(rows: list[dict], landing_dir: Path) -> Path:
    """Write the API response to a local gzip JSON-lines file."""
    landing_dir.mkdir(parents=True, exist_ok=True)
    for stale in landing_dir.glob("part-*.jsonl.gz"):
        stale.unlink()

    path = landing_dir / "part-00000.jsonl.gz"
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False))
            fh.write("\n")
    return path


def load_to_bronze(
    files: list[Path], dataset: str, period: str, row_count: int, source_url: str, where: str
) -> str:
    """Replace the bronze partition of `period` with `files`. Returns the partition path."""
    if not files or row_count == 0:
        raise ValueError(f"No rows fetched for period {period}; refusing to overwrite bronze")

    partition = Path(lake_path("bronze", dataset, f"period={period}"))
    if partition.exists():
        shutil.rmtree(partition)
    partition.mkdir(parents=True)

    for path in files:
        shutil.move(str(path), partition / path.name)

    manifest = {
        "dataset": dataset,
        "period": period,
        "row_count": row_count,
        "files": [p.name for p in files],
        "source_url": source_url,
        "where": where,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    (partition / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info("Loaded %d rows to %s", row_count, partition)
    return str(partition)
