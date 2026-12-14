"""Chạy từng notebook bằng kernel riêng, lưu bản đã thực thi ngoài Git."""
import argparse
from pathlib import Path

import nbformat
from nbclient import NotebookClient

from lakehouse import PROJECT_ROOT


def execute(output: Path, start: int = 0):
    output.mkdir(parents=True, exist_ok=False)
    for path in sorted((PROJECT_ROOT / "notebooks").glob("*.ipynb")):
        if int(path.name[:2]) < start:
            continue
        print("RUN", path.name, flush=True)
        nb = nbformat.read(path, as_version=4)
        try:
            NotebookClient(nb, timeout=1800, kernel_name="python3").execute(cwd=str(path.parent))
        finally:
            nbformat.write(nb, output / path.name)
        cells = [cell for cell in nb.cells if cell.cell_type == "code"]
        assert cells and all(cell.execution_count is not None for cell in cells)
        print("OK", path.name, len(cells), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--start", type=int, default=0)
    args = parser.parse_args()
    execute(args.output, args.start)
