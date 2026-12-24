"""Pruebas compatibles con pytest y unittest. Sin llamadas al monitor."""
import json
import unittest
from corpus import OUT, anchors, build, duplicate_groups, grams, registry


class CorpusTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.index = build()
        cls.records = {row['video_id']: row for row in cls.index['records']}

    def test_replay(self) -> None:
        self.assertEqual(json.loads(OUT.read_text('utf8')), self.index)
        self.assertEqual((self.index['txt_total'], self.index['channel_total']), (546, 161))
        self.assertEqual(self.index['youtube_quota_units'], 0)

    def test_attribution(self) -> None:
        self.assertEqual(len(self.records), 13)
        self.assertEqual(sum(r['sample'] == 'literal_match' for r in self.records.values()), 11)
        self.assertEqual({k for k, r in self.records.items() if r['c1_selection'] == 'principal'},
                         {'I_KGgQAM1iU', 'IRN1524MV00'})
        for row in self.records.values():
            self.assertEqual(row['kind'], 'external')
            self.assertEqual(row['channel'], 'Santiago Bilinkis')
            self.assertEqual(row['use'], 'reference_only')

    def test_distinct_time_evidence(self) -> None:
        parts = [p for row in self.records.values() for p in row['parts']]
        self.assertEqual(len(parts), 65)
        self.assertEqual(sum(p['start_s'] is not None for p in parts), 35)
        self.assertEqual(sum(bool(p['inferred_interval_s']) for p in parts), 5)
        self.assertEqual(sum(p['txt_gap'] == 'posterior_al_recorte' for p in parts), 13)
        third = self.records['OtbHrLODinY']['parts'][2]
        self.assertIsNone(third['start_s'])
        self.assertEqual(third['txt_offset'], 7155)
        self.assertEqual(third['inferred_interval_s'], [482, 489])

    def test_txt_only(self) -> None:
        only = [r for r in self.records.values() if r['parts'] and not r['segments']['count']]
        self.assertEqual(len(only), 5)
        self.assertTrue(all(not p['inferred_interval_s'] and p['segment'] is None
                            for r in only for p in r['parts']))
        self.assertEqual(sum('possible_short_txt' in r['flags'] for r in self.records.values()), 4)

    def test_negatives(self) -> None:
        for key in ['p7d2Lii7uVM', 'rok3xsLD5ek']:
            self.assertEqual(self.records[key]['parts'], [])
            self.assertIsNone(self.records[key]['c1_selection'])
        clips = self.index['possible_clips']
        self.assertEqual(len(clips), 32)
        self.assertEqual(sum(c['shared_txt'] / c['distinct_8grams'] < .3 for c in clips), 3)
        self.assertEqual(next(c['possible_parent'] for c in clips if c['video_id'] == 'rok3xsLD5ek'),
                         'OtbHrLODinY')

    def test_duplicates(self) -> None:
        self.assertEqual(duplicate_groups({'b':'uno   dos', 'a':'uno\ndos', 'c':'uno'}), [['a', 'b']])
        self.assertEqual(grams('á b c d e f g h.'), grams('A B C D E F G H'))
        self.assertFalse(grams('demasiado breve'))
        with self.assertRaises(ValueError):
            registry('{"video_id":"a"}\n{"video_id":"a"}')

    def test_invalid_anchors(self) -> None:
        for txt, seg in [(None, None), (dict(posicion=0, palabras='Parte 1'), None),
                         (None, dict(indice=0, inicio_s=1))]:
            with self.assertRaises(ValueError):
                anchors(dict(partes=[dict(parte='1', marcador_txt=txt, marcador_segmentos=seg)]),
                        'nada', [])


if __name__ == '__main__':
    unittest.main()
