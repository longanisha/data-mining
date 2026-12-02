"""Download pinned multi-source datasets and deterministically sample multi-month clickstream sessions."""
import argparse
import csv
import gzip
import hashlib
import json
import time
import urllib.request
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

SOURCES = {
    '2019-Oct.csv.gz': 'https://data.rees46.com/datasets/marketplace/2019-Oct.csv.gz',
    '2019-Nov.csv.gz': 'https://data.rees46.com/datasets/marketplace/2019-Nov.csv.gz',
    'creditcard.csv': 'https://storage.googleapis.com/download.tensorflow.org/data/creditcard.csv',
    'ieee_train_transaction.csv': 'https://huggingface.co/datasets/aliceczr/ieee-fraud-detection/resolve/main/train_transaction.csv',
    'ieee_train_identity.csv': 'https://huggingface.co/datasets/aliceczr/ieee-fraud-detection/resolve/main/train_identity.csv',
    'sparkov_transactions.parquet': 'https://huggingface.co/datasets/alenc123/credit-card-fraud/resolve/main/credit_card_transactions.parquet',
    'card_transdata.parquet': 'https://openml.org/datasets/0004/45955/dataset_45955.pq',
}

EXPECTED_SHA256 = {
    '2019-Oct.csv.gz': '8ebca1ad741295297368f2cf0315e3f36853a1a11768fb16babf8c9b83838147',
    '2019-Nov.csv.gz': '7d9932fdf2667f3d800655f55a623d7f71b22ff8d606da55bf93cfc307ebf213',
    'creditcard.csv': '76274b691b16a6c49d3f159c883398e03ccd6d1ee12d9d8ee38f4b4b98551a89',
    'ieee_train_transaction.csv': '3a5c83ab6b3cc13dcabe5ffa9f522307fd5f7f7b6e6f6a60c32284ca6283d642',
    'ieee_train_identity.csv': 'b63c725d8377be90a995268d97f347c17d456b95db45807adcf9f59cd603c37c',
    'sparkov_transactions.parquet': 'e6e8029bd06f0c193ea0804a792d6654d08c1838a1854a874b6f7c4b855c956e',
    'card_transdata.parquet': '66d93635ba459f2971562893e302bf753a916c940c7430cbc357bd294a6b9c19',
}

REES46_FILES = [
    (1, '2019-Oct.csv.gz'),
    (3, '2019-Nov.csv.gz'),
]

EXPECTED_HEADER = [
    'event_time', 'event_type', 'product_id', 'category_id',
    'category_code', 'brand', 'price', 'user_id', 'user_session',
]


def download() -> None:
    raw = ROOT / 'data/raw'
    raw.mkdir(parents=True, exist_ok=True)
    for name, url in SOURCES.items():
        dest = raw / name
        if not dest.exists():
            part = Path(str(dest) + '.part')
            with urllib.request.urlopen(url, timeout=180) as r, open(part, 'wb') as out:
                while chunk := r.read(8 * 1024 * 1024):
                    out.write(chunk)
            part.replace(dest)


def extract(threshold: int = 65) -> None:
    t = time.perf_counter()
    download()
    counts = {
        'raw_events': 0,
        'sample_events': 0,
        'missing_session_excluded': 0,
        'event_types': {},
        'raw_events_by_file': {},
        'sample_events_by_file': {},
    }
    dest = ROOT / 'data/staging/sample.csv'
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = Path(str(dest) + '.part')

    with open(part, 'w', newline='') as out:
        writer = csv.writer(out)
        writer.writerow(['source_key', 'source_row'] + EXPECTED_HEADER)
        for source_key, fname in REES46_FILES:
            file_raw = 0
            file_sample = 0
            with gzip.open(ROOT / 'data/raw' / fname, 'rt', newline='') as f:
                reader = csv.reader(f)
                header = next(reader)
                assert header == EXPECTED_HEADER, (fname, header)
                for rownum, row in enumerate(reader, 1):
                    counts['raw_events'] += 1
                    file_raw += 1
                    typ = row[1]
                    counts['event_types'][typ] = counts['event_types'].get(typ, 0) + 1
                    if not row[8] or not row[7]:
                        counts['missing_session_excluded'] += 1
                        continue
                    # Stable composite session selection across Oct+Nov 2019 preserves boundary-crossing sessions.
                    if zlib.crc32((row[7] + '|' + row[8]).encode()) % 1000 < threshold:
                        writer.writerow([source_key, rownum] + row)
                        counts['sample_events'] += 1
                        file_sample += 1
                    if rownum % 10_000_000 == 0:
                        print(fname, rownum, counts['sample_events'], flush=True)
            counts['raw_events_by_file'][fname] = file_raw
            counts['sample_events_by_file'][fname] = file_sample
    part.replace(dest)

    counts.update(
        sample_rule=f'crc32(user_id|user_session) % 1000 < {threshold}',
        seconds=time.perf_counter() - t,
        files={},
    )
    for name, url in SOURCES.items():
        h = hashlib.sha256()
        p = ROOT / 'data/raw' / name
        with p.open('rb') as f:
            while b := f.read(8 * 1024 * 1024):
                h.update(b)
        digest = h.hexdigest()
        assert digest == EXPECTED_SHA256[name], 'Source file differs from the assessed snapshot: ' + name
        counts['files'][name] = {'url': url, 'bytes': p.stat().st_size, 'sha256': digest}

    (ROOT / 'results').mkdir(exist_ok=True)
    (ROOT / 'results/source_audit.json').write_text(json.dumps(counts, indent=2))
    print(json.dumps(counts, indent=2), flush=True)
    assert counts['sample_events'] >= 5_000_000, 'Increase sampling threshold for the assessed run.'


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--threshold', type=int, default=65)
    extract(p.parse_args().threshold)
