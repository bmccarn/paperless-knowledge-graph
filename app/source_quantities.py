"""Exact quantity presence in original prose and structurally certified tables.

These facts supplement semantic verification; they never prove a row's role or
replace original quotes. No arithmetic, scale conversion or currency inference.
"""
from collections import Counter
from decimal import Decimal
import re
import unicodedata
from markdown_it import MarkdownIt
from app.source_dates import VALUE_UNIT_NAMES

NUMBER = r'[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?:[eE][+-]?\d+)?'
_NUMBERS = re.compile(r'(?<![\w.,])' + NUMBER + r'(?!\d|[.,]\d)')
_CURRENCY_AMOUNT = re.compile(NUMBER + r'(?!\w|[.,]\d)')
_NUMERIC_COMPARISON = re.compile(r'(?P<op>[<>]=?)[ \t]*(?P<number>' + NUMBER + r')')
_TABLE_MARKDOWN = MarkdownIt('commonmark').enable('table')
_CURRENCY_SYMBOL = {'USD': '$', 'CAD': '$', 'AUD': '$', 'EUR': '€', 'GBP': '£'}
_CURRENCIES = {'USD', 'EUR', 'GBP', 'CAD', 'AUD', 'JPY', '$', '€', '£'}
_BASES = sorted({unit.split('/')[0] for unit in VALUE_UNIT_NAMES}, key=lambda unit: (-len(unit), unit))
_BASE_PATTERN = re.compile('|'.join(re.escape(unit) for unit in _BASES))
_MERIDIEM = re.compile(r'[ap]\.m\.', re.I)
_POWERS = frozenset('⁰¹²³⁴⁵⁶⁷⁸⁹⁺⁻')
_SCALE_WORDS = re.compile(r'\b(?:hundreds?|thousands?|millions?|billions?|trillions?|scaled?|scaling|factor|times|multiple|per|x|k|m|b|t|bn|mn|mm|tn|kilo|mega|giga)\b', re.I)


# A complete field has a simple unit label and one unqualified numeric value within its paragraph.
_FIELD = re.compile(
    r"(?:\A|(?<=[.;])[ \t]+|[.;][ \t]*(?:\r\n|\r|\n)[ \t]*)"
    r"(?P<label>[A-Za-z][A-Za-z '\-]* \([^)\s]+\)):"
    r"[ \t]*(?P<number>" + NUMBER + r")"
    r"(?=[.;](?:[ \t]+|[ \t]*(?:\r\n|\r|\n)|\Z)|[ \t]*(?:\r\n|\r|\n)?\Z)")


def _unit_continuation(char):
    category = unicodedata.category(char)
    return category[0] in {'L', 'N', 'M'} or category in {'Pc', 'Sm'} or char in '/°^+−-·⋅×'


def _unit_tokens(text):
    """Consume maximal unit-like tokens without regex suffix backtracking."""
    tokens, consumed = [], 0
    meridiem_letters = set()
    for marker in _MERIDIEM.finditer(text):
        first, last = marker.span()
        if ((first and (_unit_continuation(text[first - 1]) or text[first - 1] == '.'))
                or (last < len(text) and (_unit_continuation(text[last]) or text[last] == '.'))):
            continue
        meridiem_letters.add(first + 2)
    for match in _BASE_PATTERN.finditer(text):
        first, last = match.span()
        if first in meridiem_letters:
            continue
        # A slash may separate two explicitly prefixed currency amounts. Keep
        # consumed compound units intact and require the complete amount here.
        currency_after_separator = False
        if first and text[first - 1] == '/' and match.group() in _CURRENCIES:
            amount_start = last
            while amount_start < len(text) and text[amount_start].isspace():
                amount_start += 1
            compound_denominator = bool(tokens and tokens[-1][1] == first and tokens[-1][2].endswith('/'))
            currency_after_separator = (not compound_denominator
                and _CURRENCY_AMOUNT.match(text, amount_start) is not None)
        if first < consumed or (first and (text[first - 1].isalpha()
                or text[first - 1] in "_'’" or (text[first - 1] == '/' and not currency_after_separator))):
            continue
        following = text[last:last + 1]
        if following and following.isalpha() and unicodedata.category(following) != 'Lm':
            continue
        base = match.group()
        extend = bool(following and ((not following.isalnum() and _unit_continuation(following)) or unicodedata.category(following) == 'Lm' or following in _POWERS
                                    or (base not in _CURRENCIES and unicodedata.category(following)[0] == 'N')))
        if base in _CURRENCIES and following in {'+', '-'}:
            extend = False  # A signed currency amount is not a physical-unit suffix.
        if extend:
            while last < len(text) and _unit_continuation(text[last]):
                last += 1
        tokens.append((first, last, text[first:last]))
        consumed = last
    return tokens


def _power_suffix(text):
    if not text or text.isdecimal() or all(char in _POWERS for char in text):
        return True
    return text.startswith('^') and text[1:].lstrip('+-').isdecimal() and not text[1:].startswith(('++', '--', '+-', '-+'))


def _label_identity(unit):
    parts = unit.split('/')
    base = _BASE_PATTERN.match(parts[0])
    if base is None or not _power_suffix(parts[0][base.end():]):
        return False
    if base.group() in _CURRENCIES and parts[0] != base.group():
        return False
    for part in parts[1:]:
        index = 0
        while index < len(part) and (part[index].isalpha() or part[index] == '°'):
            index += 1
        if not index or not _power_suffix(part[index:]):
            return False
    return True


def _physical_lines(text):
    # MarkdownIt maps CR/LF physical lines, not Python's additional Unicode separators.
    return [match.group() for match in re.finditer(r'[^\r\n]*(?:\r\n|\r|\n|$)', text) if match.group()]


def _rows(text):
    lines = [line.rstrip('\r\n') for line in _physical_lines(text)]
    def cells(line):
        # Unsupported row syntax grants no values, even beside a valid row.
        if '\\' in line or '|' not in line:
            return None
        value = line.strip()
        return [cell.strip() for cell in value.removeprefix('|').removesuffix('|').split('|')]

    # Skipped markup can open a literal region spanning otherwise complete rows.
    if len(lines) < 3 or '`' in text or '<' in lines[0] or '>' in lines[0]:
        return None
    headings, separator = cells(lines[0]), cells(lines[1])
    if (not headings or separator is None or len(separator) != len(headings)
            or not all(re.fullmatch(r':?-{3,}:?', cell) for cell in separator)):
        return None
    rows = []
    for line in lines[2:]:
        row = cells(line)
        complete = row is not None and len(row) == len(headings)
        if '<' in line or '>' in line:
            if not complete or any(not _NUMERIC_COMPARISON.fullmatch(cell.replace('−', '-'))
                                   for cell in row if '<' in cell or '>' in cell):
                return None
        if complete:
            rows.append(row)
    return headings, rows


def quantity_ranges(original):
    """Certify whole tables and labelled fields before any original text is sliced."""
    lines = _physical_lines(original)
    starts = [0]
    for line in lines:
        starts.append(starts[-1] + len(line))
    tables, fields = [], []
    for token in _TABLE_MARKDOWN.parse(original):
        if token.map is None or token.type not in {'table_open', 'inline'}:
            continue
        first, last = token.map
        block = ''.join(lines[first:last])
        if token.type == 'inline':
            if '(' in block and not any(t.type in {'code_inline', 'html_inline'} for t in token.children or []):
                for match in _FIELD.finditer(block.replace('−', '-')):
                    if _label_unit(match['label']):
                        fields.append([starts[first] + match.start('label'), starts[first] + match.end('number')])
        elif _rows(block) is not None:
            left = starts[first] + len(block) - len(block.lstrip())
            right = starts[last] - (len(block) - len(block.rstrip()))
            tables.append([left, right])
    return tables, fields


def _label_unit(label):
    label = label.strip()
    tokens = _unit_tokens(label)
    if len(tokens) != 1:
        return None
    first, last, unit = tokens[0]
    prefix, suffix = label[:first], label[last:]
    if suffix == ')' and prefix.endswith('('):
        prefix, suffix = prefix[:-1], ''
    if suffix or (prefix and not re.fullmatch(r"[A-Za-z][A-Za-z '\-]*\s+", prefix)):
        return None
    if _SCALE_WORDS.search(prefix) or not _label_identity(unit):
        return None
    return unit


def _has_unit_annotation(label):
    return any(_label_identity(unit) or '/' in unit or '^' in unit for _, _, unit in _unit_tokens(label)) or any(code in label for code in _CURRENCIES if code.isalpha())


def field_quantities(quote, ranges):
    pairs = set()
    for start, end in ranges:
        label, number = quote[start:end].rsplit(':', 1)
        pairs.add((Decimal(number.strip().replace(',', '').replace('−', '-')), _label_unit(label)))
    return pairs


_MEASUREMENT_HEADER = re.compile(
    r"(?:(?:observed|measured|actual|before|after|initial|final|current|prior|previous|baseline|mean)"
    r"(?: (?:value|result|reading|measurement))?|value|result|reading|measurement)")
_COMPARATOR = re.compile(r"\b(?:references?|ranges?|targets?|limits?|thresholds?)\b", re.I)


def _table_entries(original_quote, certified_ranges):
    pairs, compared = set(), set()
    for first, last in certified_ranges:
        table = _rows(original_quote[first:last])
        if table is None:
            continue
        headings, rows = table
        unit_columns = [i for i, heading in enumerate(headings) if heading.casefold() in {'unit', 'units'}]
        if len(unit_columns) > 1:
            continue
        column_units = [_label_unit(heading) for heading in headings]
        excluded = set()
        if unit_columns:
            excluded = {i for i, heading in enumerate(headings) if _COMPARATOR.search(heading)}
            roles = [heading[:heading.rindex(unit)].rstrip(' (') if unit else heading
                     for heading, unit in zip(headings, column_units)]
            roles = [' '.join(role.casefold().split()) for role in roles]
            role_counts = Counter(roles)
            excluded.update(i for i, role in enumerate(roles) if role_counts[role] != 1)
            measured = {i for i, role in enumerate(roles) if _MEASUREMENT_HEADER.fullmatch(role)}
            label_columns = [i for i, unit in enumerate(column_units)
                             if i != unit_columns[0] and i not in excluded and not unit]
        for row in rows:
            row_label = "" if (unit_columns == [0] or 0 in excluded) else row[0]
            row_unit = _label_unit(row_label)
            unit_cell = None
            raw_unit = ""
            if unit_columns:
                raw_unit = row[unit_columns[0]]
                if raw_unit and _label_unit(raw_unit) == raw_unit:
                    unit_cell = raw_unit
                    # Descriptive cells may qualify a measurement regardless of their position.
                    for i in label_columns:
                        label = row[i]
                        normalized_label = label.replace('−', '-')
                        if i in measured and (re.match(r"[+-]?\d", normalized_label)
                                              or _NUMERIC_COMPARISON.fullmatch(normalized_label)):
                            continue
                        if (_SCALE_WORDS.search(label) or _has_unit_annotation(label)) and _label_unit(label) != unit_cell:
                            unit_cell = None
                            break
            for index, cell in enumerate(row):
                cell = cell.replace('−', '-')
                if index in excluded:
                    continue
                comparison = None
                if re.fullmatch(NUMBER, cell):
                    amount_text = cell
                else:
                    comparison = _NUMERIC_COMPARISON.fullmatch(cell)
                    if comparison is None:
                        continue
                    amount_text = comparison.group('number')
                column_unit = column_units[index]
                # A unit-bearing but unsupported label must not be bypassed by the other axis.
                axis_labels = (headings[index], row_label)
                parsed = (column_unit, row_unit)
                if any(_has_unit_annotation(label) and unit is None for label, unit in zip(axis_labels, parsed)):
                    continue
                if column_unit and row_unit and column_unit != row_unit:
                    continue
                unit = column_unit or row_unit
                if unit_columns:
                    if index in measured:
                        if unit_cell is None:
                            unit = column_unit if (column_unit and not raw_unit) else None
                        elif unit and unit != unit_cell:
                            continue
                        else:
                            unit = unit_cell
                    else:
                        # Other columns can only supply their own explicit unit.
                        unit = column_unit
                if unit:
                    amount = Decimal(amount_text.replace(',', ''))
                    if comparison is not None:
                        compared.add((comparison.group('op'), amount, unit))
                    else:
                        pairs.add((amount, unit))
    return pairs, compared


def table_quantities(original_quote, certified_ranges):
    return _table_entries(original_quote, certified_ranges)[0]


def table_compared_quantities(original_quote, certified_ranges):
    return _table_entries(original_quote, certified_ranges)[1]


# Limit the object to a noun phrase. A directional verb in another clause
# must never lend its sign to this amount.
_CURRENCY_PREFIX = "|".join(re.escape(unit) for unit in sorted(_CURRENCIES))
_OBJECT_BRIDGE = (
    r"(?:and|or|nor|but|yet|if|unless|when|while|as|although|because|since|then|which|that|who|whose|"
    r"not|no|never|without|instead|rather|than|to|from|by|is|are|was|were|be|been|being|am|has|have|had|"
    r"do|does|did|can|could|will|would|shall|should|may|might|must|rose|grew|fell|went|rise[sn]?|"
    r"grows?|falls?|var(?:y|ies)|differs?|increase[ds]?|decrease[ds]?|reduce[ds]?|lowers?|"
    r"rais(?:e[ds]?|ing)|boost(?:ed|s|ing)?|exceed(?:ed|s|ing)?|improv(?:e[ds]?|ing)|worsen(?:ed|s|ing)?|"
    r"outweigh(?:ed|s|ing)?|caus(?:e[ds]?|ing)|generat(?:e[ds]?|ing)|produc(?:e[ds]?|ing)|"
    r"creat(?:e[ds]?|ing)|expand(?:ed|s|ing)?|shrink(?:s|ing)?|shrank|drove|led|made|lost|"
    r"[a-z]+ed(?=[ \t]+by\b)|[a-z]+n['’]t)\b")
_OBJECT_WORD = r"(?!" + _OBJECT_BRIDGE + r")[^\W_]+(?:[-'’][^\W_]+)*"
_REDUCTION = re.compile(
    r"\b(?P<verb>reduce[ds]?|decrease[ds]?|lower(?:ed|s)?)"
    r"(?P<obj>(?:[ \t]+" + _OBJECT_WORD + r"){0,8})[ \t]+by[ \t]+"
    r"(?:(?:" + _CURRENCY_PREFIX + r")[ \t]*)?(?=\d)", re.I)
_DETERMINER_TAIL = re.compile(
    r"\b(?:the|an?|my|your|his|her|its|our|their)(?:[ \t]+|[ \t]*(?:\r\n|\r|\n)[ \t]*)$", re.I)
_AUXILIARY_TAIL = re.compile(
    r"\b(?:to|will|would|shall|should|can|could|may|might|must|do|does|did)(?:[ \t]+|[ \t]*(?:\r\n|\r|\n)[ \t]*)$", re.I)
_PREP_TAIL = re.compile(
    r"\b(?:with|for|from|at|in|on|of|under|over|through|into|after|before|despite|given|using)(?:[ \t]+|[ \t]*(?:\r\n|\r|\n)[ \t]*)$", re.I)
_OBJ_DETERMINER = re.compile(r"^[ \t]+(?:the|an?|my|your|his|her|its|our|their|this|that|these|those)\b", re.I)
_LEADING_COMPARATOR = re.compile(r"(?<![-<>!=])(?P<op>[<>]=?)[ \t]*(?:(?:" + _CURRENCY_PREFIX + r")[ \t]*)?$")


def signed_changes(text, *, clipped=False):
    def signed(match):
        preceding = text[:match.start()]
        clause = re.split(r"[!?;]|(?:\r\n|\r|\n)[ \t]*(?:\r\n|\r|\n)|\.(?=\s|$)", preceding)[-1]
        # An excerpt can omit a negation at the start of its first clause.
        if clipped and clause == preceding:
            return match.group()
        verb = match.group('verb').casefold()
        obj = match.group('obj')
        if obj:
            if verb == 'lower' and not _AUXILIARY_TAIL.search(clause) and not (_OBJ_DETERMINER.match(obj) and clause.strip()):
                return match.group()  # Bare “lower” without an auxiliary or determiner object can be an adjective.
            if verb in {'lowered', 'reduced', 'decreased'} and (
                    not clause.strip() or _PREP_TAIL.search(clause)
                    or re.search(r"\bto(?:[ \t]+|[ \t]*(?:\r\n|\r|\n)[ \t]*)$", clause, re.I)):
                return match.group()
        if _DETERMINER_TAIL.search(clause):
            return match.group()  # “The lower fee” describes the fee.
        if re.search(r"\b(?:not|never|no|neither|without|hardly|cannot)\b|n['’]t\b", clause, re.I):
            return match.group()
        return match.group() + (' -' if match.group()[-1].isalpha() else '-')
    return _REDUCTION.sub(signed, text)


def unit_names(text):
    return {unit for _, _, unit in _unit_tokens(text)}


def prose_quantity_occurrences(text):
    tokens = _unit_tokens(text)
    starts = {first: unit for first, _, unit in tokens}
    occurrences = set()
    for match in _NUMBERS.finditer(text):
        first, last = match.span()
        after = last
        while after < len(text) and text[after].isspace():
            after += 1
        amount = Decimal(match.group().replace(',', ''))
        if after in starts:
            op_match = _LEADING_COMPARATOR.search(text[:first])
            occurrences.add((op_match.group('op') if op_match else '', amount, starts[after]))
    for unit_first, last, unit in tokens:
        if unit not in _CURRENCIES:
            continue
        while last < len(text) and text[last].isspace():
            last += 1
        amount = _CURRENCY_AMOUNT.match(text, last)
        if amount is not None:
            op_match = _LEADING_COMPARATOR.search(text[:unit_first])
            occurrences.add((op_match.group('op') if op_match else '', Decimal(amount.group().replace(',', '')), unit))
    return occurrences


def prose_quantities(text):
    return {(amount, unit) for _, amount, unit in prose_quantity_occurrences(text)}


def source_currency_units(units):
    return set(units) | {_CURRENCY_SYMBOL[unit] for unit in units if unit in _CURRENCY_SYMBOL}


def source_currency_quantities(pairs):
    return set(pairs) | {(amount, _CURRENCY_SYMBOL[unit]) for amount, unit in pairs if unit in _CURRENCY_SYMBOL}


def source_currency_compared_quantities(triples):
    return set(triples) | {(op, amount, _CURRENCY_SYMBOL[unit]) for op, amount, unit in triples if unit in _CURRENCY_SYMBOL}
