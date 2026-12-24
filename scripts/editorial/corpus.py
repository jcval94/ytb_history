"""A2. Índice técnico externo sobre un corte Git inmutable, sin red ni modelos."""
from __future__ import annotations

import argparse
from collections import defaultdict
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import subprocess
import unicodedata
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
BASE = '93012658925e783544fd0ca9d527ef4eba90ed57'
TREE = '768f8504c64bf4aab61deb84b810e7b0bb8f0c25'
C1 = 'e0af0def38894d550f8f383ca5b8903870f8f72d'
C1_BLOB = 'cdc4e052f9569385fccae4f6931ee753a469a44f'
NEGATIVES = {'p7d2Lii7uVM': 'interview', 'rok3xsLD5ek': 'figurative_clip'}
CHANNEL = 'UC5PwIMtLiIBCBhsu8f_-6UQ'
PHRASE = 'futuro en construcción'
OUT = ROOT / 'data/editorial/index/fec-9301265.json'


def git(*args: str, data: bytes | None = None) -> bytes:
    return subprocess.check_output(['git', '-C', str(ROOT), *args], input=data)


def tree() -> dict[str, str]:
    # Also works on a shallow checkout containing the same transcription subtree.
    if subprocess.run(['git', '-C', str(ROOT), 'cat-file', '-e', TREE],
                      stderr=subprocess.DEVNULL).returncode:
        raise ValueError(f'Falta el árbol de transcripciones. Recuperar el commit {BASE}')
    files = {}
    for row in git('ls-tree', '-rz', TREE).decode().split('\0'):
        if row:
            meta, path = row.split('\t', 1)
            if meta.split()[1] == 'blob':
                files[path] = meta.split()[2]
    return files


def read_many(files: dict[str, str]) -> dict[str, str]:
    stream = git('cat-file', '--batch', data=''.join(b + '\n' for b in files.values()).encode())
    result, offset = {}, 0
    for path, oid in files.items():
        end = stream.index(b'\n', offset)
        sha, kind, size = stream[offset:end].decode().split()
        if sha != oid or kind != 'blob':
            raise ValueError(path)
        offset = end + 1 + int(size)
        result[path] = stream[end + 1:offset].decode('utf-8-sig')
        offset += 1
    return result


def rows(raw: str) -> list[dict]:
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def registry(raw: str) -> dict[str, dict]:
    result = {}
    for row in rows(raw):
        key = row['video_id']
        if key in result:
            raise ValueError(f'ID repetido en registro: {key}')
        result[key] = row
    return result


def duplicate_groups(texts: dict[str, str]) -> list[list[str]]:
    groups = defaultdict(list)
    for key, text in sorted(texts.items()):
        normalized = ' '.join(text.split())
        if normalized:
            groups[sha256(normalized.encode()).hexdigest()].append(key)
    return [ids for ids in groups.values() if len(ids) > 1]


def grams(text: str) -> set[tuple[str, ...]]:
    simple = ''.join(unicodedata.normalize('NFD', c)[0].lower() for c in text)
    words = re.sub(r'[^a-z0-9%]+', ' ', simple).split()
    return set(zip(*(words[i:] for i in range(8))))


def clips(texts: dict[str, str], timed: dict[str, str]) -> list[dict]:
    """Compare short texts against each parent's two sources without joining boundaries."""
    parents = {key: (grams(texts[key]), grams(value)) for key, value in timed.items()}
    result = []
    for key in sorted(texts.keys() - parents.keys()):
        query = grams(texts[key])
        if not query:
            continue
        scores = []
        for parent, (txt, seg) in parents.items():
            a, b = query & txt, query & seg
            scores.append((len(a | b), parent, len(a), len(b)))
        total, parent, a_count, b_count = max(scores)
        if total / len(query) >= .30:
            result.append(dict(video_id=key, possible_parent=parent, distinct_8grams=len(query),
                               shared=total, shared_txt=a_count, shared_segments=b_count,
                               independent=False))
    return result


def anchors(ep: dict, txt: str, segments: list[dict]) -> list[dict]:
    """Project the pinned C1 annotations without duplicating its detector or prose."""
    result = []
    seen = set()
    for part in ep['partes']:
        label = part['parte']
        a, b = part['marcador_txt'], part['marcador_segmentos']
        interval = part.get('intervalo_inferido_s')
        if label in seen or not (a or b):
            raise ValueError('Parte repetida o sin evidencia')
        seen.add(label)
        if a and (a['posicion'] < 0 or not txt[a['posicion']:].casefold().startswith(a['palabras'].casefold())):
            raise ValueError('Posición TXT')
        if b:
            i = b['indice']
            if not 0 <= i < len(segments) or abs(segments[i]['start_seconds'] - b['inicio_s']) > .06:
                raise ValueError('Tiempo de segmento')
        if interval and (b or not segments or not 0 <= interval[0] < interval[1] <= segments[-1]['end_seconds']):
            raise ValueError('Intervalo inferido incompatible')
        result.append(dict(label=label, txt_offset=a['posicion'] if a else None,
                           segment=b['indice'] if b else None, start_s=b['inicio_s'] if b else None,
                           inferred_interval_s=interval, txt_gap=part.get('motivo_ausencia_txt')))
    return result


def inspect(key: str, txt: str, segments: list[dict], meta: dict, source: dict, ep: dict | None) -> dict:
    if (source['video_id'] != key or meta['video_id'] != key or meta['channel_id'] != CHANNEL
            or source['channel_id'] != CHANNEL or meta['channel_name'] != source['channel_name']):
        raise ValueError(f'{key}: atribución')
    if sha256(txt.encode()).hexdigest() != meta['text_sha256']:
        raise ValueError(f'{key}: hash TXT')
    if len(segments) != (meta.get('segment_count') or 0):
        raise ValueError(f'{key}: recuento de segmentos')
    last = -1.0
    for i, row in enumerate(segments):
        start, end = row['start_seconds'], row['end_seconds']
        if (row['video_id'] != key or row['segment_index'] != i or not math.isfinite(end)
                or not 0 <= start <= end or start < last):
            raise ValueError(f'{key}: segmento {i}')
        last = start
    parts = anchors(ep, txt, segments) if ep else []
    a = len(txt.split())
    b = sum(len(row['text'].split()) for row in segments)
    flags = []
    if not segments:
        flags.append('no_segments')
    elif a < .8 * b:
        flags.append('possible_short_txt')
    elif b < .8 * a:
        flags.append('possible_short_segments')
    if not re.search(r'[.!?…][»"”]*$', txt.strip()):
        flags.append('open_txt_tail')
    if any(m['txt_gap'] == 'omision_del_transcriptor' for m in parts):
        flags.append('internal_txt_gap')
    if segments and any(m['segment'] is None for m in parts):
        flags.append('internal_segment_gap')
    return dict(video_id=key, url=f'https://youtu.be/{key}', title=source['title'],
                channel_id=source['channel_id'], channel=source['channel_name'],
                kind='external', use='reference_only', sample=NEGATIVES.get(key, 'literal_match'),
                c1_selection=ep['decision'] if ep else None,
                c1_txt_status=ep['fuentes']['cobertura']['estado'] if ep else None,
                txt=dict(words=a, model=meta.get('transcription_model')),
                segments=dict(count=len(segments), words=b, model=meta.get('timestamp_model')),
                flags=flags, parts=parts)


def build() -> dict[str, Any]:
    files = tree()
    reg = 'transcript_registry.jsonl'
    raw = read_many({p: b for p, b in files.items() if p == reg or p.endswith('/transcript.txt')})
    sources = registry(raw.pop(reg))
    texts = {path.split('/')[1]: text for path, text in raw.items()}
    if len(texts) != len(raw) or texts.keys() - sources.keys():
        raise ValueError('Fuentes ambiguas')
    channel = {k: t for k, t in texts.items() if sources[k]['channel_id'] == CHANNEL}
    hits = {k for k, text in channel.items() if PHRASE in text.casefold()}
    if hits & NEGATIVES.keys() or not NEGATIVES.keys() <= channel.keys():
        raise ValueError('Control negativo inválido')
    if subprocess.run(['git', '-C', str(ROOT), 'cat-file', '-e', C1_BLOB],
                      stderr=subprocess.DEVNULL).returncode:
        raise ValueError(f'Falta C1. Ejecutar git fetch --depth=1 origin {C1}')
    index = json.loads(git('cat-file', 'blob', C1_BLOB))
    episodes = {e['video_id']: e for e in index['episodios']}
    if (index['esquema'] != 'fec.indice.v1' or index['revision_datos'] != BASE
            or hits != episodes.keys() or len(hits) != len(index['episodios'])):
        raise ValueError('C1 y el universo seleccionado difieren')
    records, timed = [], {}
    for key in sorted(hits | NEGATIVES.keys()):
        folder = f'videos/{key}/'
        names = ['transcript_metadata.json', 'transcript_segments.jsonl']
        blobs = {name: files[folder + name] for name in names if folder + name in files}
        inputs = read_many(blobs)
        segments = rows(inputs.get(names[1], ''))
        ep = episodes.get(key)
        if ep:
            timed[key] = ' '.join(s['text'] for s in segments)
            for field, name in [('txt', 'transcript.txt'), ('segmentos', names[1])]:
                expected = ep['fuentes'][field]
                oid = files.get(folder + name)
                if bool(expected) != bool(oid) or (oid and sha256(git('cat-file', 'blob', oid)).hexdigest()
                                                     != expected['sha256']):
                    raise ValueError(f'{key}: fuente C1 obsoleta')
        record = inspect(key, texts[key], segments, json.loads(inputs[names[0]]), sources[key], ep)
        record['blobs'] = dict(blobs, **{'transcript.txt': files[folder + 'transcript.txt']})
        records.append(record)
    return dict(schema='external-index/1', source_commit=BASE, transcripts_tree=TREE,
                c1_commit=C1, c1_blob=C1_BLOB, registry_blob=files[reg], search=PHRASE,
                youtube_quota_units=0, txt_total=len(texts), channel_total=len(channel),
                matches=len(hits), duplicate_txt_groups=duplicate_groups(texts),
                possible_clips=clips(channel, timed), records=records)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write', action='store_true', help='Crear una vez, sin sobrescribir')
    args = parser.parse_args()
    data = build()
    serialized = json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2) + '\n'
    if args.write:
        OUT.parent.mkdir(parents=True, exist_ok=True)
        with OUT.open('x', encoding='utf8', newline='\n') as f:
            f.write(serialized)
    elif serialized != OUT.read_text('utf8'):
        raise SystemExit('El índice no coincide con el corte fijado')
    print(f"{len(data['records'])} registros, {data['matches']} coincidencias. Cuota YouTube: 0.")


if __name__ == '__main__':
    main()
