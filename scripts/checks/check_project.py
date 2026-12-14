"""Check source files and the registered CSV from the project checkout."""
import ast
import csv
import json
import math
from hashlib import sha256

import yaml
from collections import Counter
from datetime import datetime

from lakehouse import PROJECT_ROOT as ROOT
from lakehouse.config import SOURCE_COLUMNS


def main():
    cells = 0
    for path in sorted((ROOT / 'notebooks').glob('*.ipynb')):
        notebook = json.loads(path.read_text(encoding='utf-8'))
        assert notebook['nbformat'] == 4, path
        for i, cell in enumerate(notebook['cells']):
            if cell['cell_type'] == 'code':
                ast.parse(''.join(cell['source']), filename=f'{path.name}:cell{i}')
                cells += 1
        print(f'Notebook OK: {path.name}')
    assert cells > 0, "Thiếu notebook"
    for folder in ("src", "pipeline", "dashboard", "scripts", "tests"):
        paths = list((ROOT / folder).rglob("*.py"))
        assert paths, folder
        for path in paths:
            ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    contract = yaml.safe_load((ROOT / "config/prereg.yaml").read_bytes())["data"]
    assert sha256((ROOT / contract["source"]).read_bytes()).hexdigest() == contract["sha256"]
    stats = Counter()
    identifiers = set()
    types = Counter()
    with (ROOT / 'data/delivery_yt.csv').open(encoding='utf-8', newline='') as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == SOURCE_COLUMNS
        for row in reader:
            stats['rows'] += 1
            assert None not in row, f'Extra CSV fields at row {stats["rows"]}'
            key = row['order_id'].strip()
            assert key and key not in identifiers, f'Missing/duplicate order_id: {key}'
            identifiers.add(key)
            types[row['aoi_type']] += 1
            try:
                start = datetime.strptime('2022-' + row['accept_time'], '%Y-%m-%d %H:%M:%S')
                end = datetime.strptime('2022-' + row['delivery_time'], '%Y-%m-%d %H:%M:%S')
                duration = (end-start).total_seconds()/60
                stats['nonpositive_duration'] += duration <= 0
                stats['duration_gt24h'] += duration > 1440
                stats['train_rows'] += start < datetime(2022, 10, 1)
                stats['test_rows'] += start >= datetime(2022, 10, 1)
            except ValueError:
                stats['bad_timestamp'] += 1
            for prefix in ['', 'accept_gps_', 'delivery_gps_']:
                try:
                    lat, lng = float(row[prefix+'lat']), float(row[prefix+'lng'])
                    valid = math.isfinite(lat) and math.isfinite(lng) and -90 <= lat <= 90 and -180 <= lng <= 180 and (lat, lng) != (0, 0)
                except ValueError:
                    valid = False
                stats[(prefix or 'receiver_')+'invalid_coordinates'] += not valid
    print(f'Parsed {cells} code cells; Python and CSV checksum OK')
    print('CSV:', json.dumps(dict(stats), sort_keys=True))
    print('Observed AOI codes:', sorted(types))


if __name__ == '__main__':
    main()
