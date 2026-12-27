"""Whole-document scans cost one pass, and return exactly what the repeated scans returned."""
import random
import re
import unittest
from unittest.mock import patch

from tests.runtime import configure_test_environment

configure_test_environment()

from app import answer_finalization, embeddings


def previous_table_regions(content):
    """The replaced implementation: offsets summed again from the first line for every table."""
    lines = content.split('\n')
    regions = []
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        if re.match(r'^\|[\s:]*-{2,}', line):
            if i > 0 and lines[i - 1].strip().startswith('|'):
                header = lines[i - 1].rstrip() + '\n' + lines[i].rstrip() + '\n'
                table_start = sum(len(lines[j]) + 1 for j in range(i - 1))
                j = i + 1
                while j < len(lines):
                    jline = lines[j].strip()
                    if jline.startswith('|'):
                        j += 1
                        continue
                    if not jline:
                        if j + 1 < len(lines) and lines[j + 1].strip().startswith('|'):
                            j += 1
                            continue
                        break
                    break
                table_end = sum(len(lines[k]) + 1 for k in range(j))
                regions.append((table_start, table_end, header))
                i = j
                continue
        i += 1
    return regions


def previous_list_marker_ranges(text):
    """The replaced implementation: every code span compared with every list marker."""
    starts = [0, *(match.end() for match in re.finditer(r"\r\n?|\n", text))]
    protected = [match.span() for match in answer_finalization._CODE_SPANS.finditer(text)]
    ranges = set()
    for token in answer_finalization._MARKDOWN.parse(text):
        if token.type != "list_item_open" or token.markup not in {"-", "+", "*"} or not token.map:
            continue
        line = token.map[0]
        first, last = starts[line], starts[line + 1] if line + 1 < len(starts) else len(text)
        marker = re.match(r" {0,3}([-+*][ \t]+)(?=\S|$)", text[first:last])
        if marker:
            start, end = first + marker.start(1), first + marker.end(1)
            if not any(a <= start < b for a, b in protected):
                ranges.add((start, end))
    return [list(pair) for pair in sorted(ranges)]


TABLE = ['| Item | Amt |\n| --- | --- |\n| a | 1 |\n| b | 2 |', '|x|\n|:--|', '| é | 金額 |\n|---|---|\n\n| 😀 | 3 |',
         '| Item |\n| --- |\n| a |\n\n\n| b |', '  | pad |  \n  | --- |\t\n  | 1 |  ']
OTHER = ['', ' ', '| --- |', '| lone row |', 'plain text', 'Größe 10 €', '\u2028odd\u0085breaks\x0c', 'long ' * 400]
MARKED = ['- item', '* `code`', '+ -5 mg', '- `open', 'close` tail', '``two', 'ticks``', '  - nested `x`', '', 'text', '1. one', '- é `😀`']


def document(rng, pieces):
    text = rng.choice(['\n', '\n\n', '\n \n']).join(rng.choice(pieces) for _ in range(rng.randint(1, 25)))
    text += rng.choice(['', '\n', '\n\n'])
    return text.replace('\n', '\r\n') if rng.random() < .3 else text


class TableRegionTests(unittest.TestCase):
    def test_random_documents_keep_their_regions_and_chunks(self):
        rng, found, at_start, at_end = random.Random(7), 0, 0, 0
        for _ in range(3000):
            text = document(rng, TABLE + OTHER)
            expected = previous_table_regions(text)
            self.assertEqual(embeddings._find_table_regions(text), expected, repr(text))
            found += len(expected)
            at_start += any(start == 0 for start, _, _ in expected)
            at_end += any(end == len(text) + 1 for _, end, _ in expected)  # no newline after the last row
            chunks = embeddings.chunk_text(text, chunk_size=400, overlap=80)
            with patch.object(embeddings, '_find_table_regions', previous_table_regions):
                self.assertEqual(embeddings.chunk_text(text, chunk_size=400, overlap=80), chunks)
        self.assertTrue(found > 3000 and at_start > 100 and at_end > 100, (found, at_start, at_end))

    def test_line_lengths_are_read_once_however_many_tables(self):
        text = '\n\n'.join(['Section\n\n' + TABLE[0]] * 200)
        calls = 0

        def counted(value):
            nonlocal calls
            calls += 1
            return len(value)

        with patch.object(embeddings, 'len', counted, create=True):
            regions = embeddings._find_table_regions(text)
        self.assertEqual(len(regions), 200)
        self.assertLess(calls, 5 * len(text.split('\n')))


class ListMarkerTests(unittest.TestCase):
    def test_random_documents_keep_their_list_markers(self):
        rng, found, guarded = random.Random(11), 0, 0
        for _ in range(3000):
            text = document(rng, MARKED)
            expected = previous_list_marker_ranges(text)
            self.assertEqual(answer_finalization._list_marker_ranges(text), expected, repr(text))
            found += len(expected)
            with patch.object(answer_finalization, '_CODE_SPANS', re.compile(r'(?!)')):
                guarded += len(answer_finalization._list_marker_ranges(text)) - len(expected)
        self.assertTrue(found > 3000 and guarded > 100, (found, guarded))


if __name__ == '__main__':
    unittest.main()
