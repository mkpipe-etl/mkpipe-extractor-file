from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from mkpipe.models import ConnectionConfig, ReplicationMethod, TableConfig
from mkpipe_extractor_file import FileExtractor


class _Expr:
    """Minimal stand-in for a Spark Column, so no SparkSession is needed."""

    def __init__(self, *parts):
        self.parts = parts

    def __ge__(self, other):
        return _Expr('>=', self, other)

    def __lt__(self, other):
        return _Expr('<', self, other)

    def __and__(self, other):
        return _Expr('&', self, other)

    def __or__(self, other):
        return _Expr('|', self, other)

    def alias(self, name):
        return _Expr('alias', self, name)


class _FakeFunctions:
    def col(self, name):
        return _Expr('col', name)

    def max(self, expr):
        return _Expr('max', expr)

    def unix_micros(self, expr):
        return _Expr('unix_micros', expr)

    def greatest(self, *exprs):
        return _Expr('greatest', *exprs)

    def lit(self, value):
        return _Expr('lit', value)


def _eval(expr, maxima):
    kind, *args = expr.parts
    if kind == 'col':
        return maxima[args[0]]
    if kind == 'lit':
        return args[0]
    if kind in ('max', 'alias'):
        return _eval(args[0], maxima)
    if kind == 'unix_micros':
        return int(_eval(args[0], maxima).timestamp() * 1_000_000)
    if kind == 'greatest':
        return max(_eval(arg, maxima) for arg in args)
    raise AssertionError(f'unexpected expression: {kind}')


class _Result:
    def __init__(self, value):
        self.value = value

    def first(self):
        return {'max_val': self.value}


class _FakeDF:
    def __init__(self, dtypes, maxima):
        self._dtypes = dtypes
        self.maxima = maxima
        self.filters = []
        self.aggs = []
        self.selects = []

    @property
    def dtypes(self):
        return self._dtypes

    def take(self, n):
        return [object()]

    def filter(self, condition):
        self.filters.append(condition)
        return self

    def agg(self, expr):
        self.aggs.append(expr)
        return _Result(_eval(expr, self.maxima))

    def select(self, expr):
        self.selects.append(expr)
        return _Result(_eval(expr, self.maxima))


@pytest.fixture(autouse=True)
def fake_functions(monkeypatch):
    import pyspark.sql.functions as F

    fake = _FakeFunctions()
    for name in ('col', 'max', 'unix_micros', 'greatest', 'lit'):
        monkeypatch.setattr(F, name, getattr(fake, name))


def _extractor():
    return FileExtractor(
        ConnectionConfig(variant='file', extra={'storage': 'local', 'format': 'parquet'})
    )


def _table(**kwargs):
    defaults = dict(
        name='events',
        target_name='raw_events',
        replication_method=ReplicationMethod.INCREMENTAL,
        iterate_column='created_at',
        iterate_column_type='datetime',
    )
    defaults.update(kwargs)
    return TableConfig(**defaults)


def _spark(df):
    spark = MagicMock()
    spark.read.format.return_value.load.return_value = df
    return spark


def _agg_kind(expr):
    if expr.parts[0] == 'alias':
        expr = expr.parts[1]
    return expr.parts[0]


def test_string_iterate_column_keeps_raw_watermark():
    df = _FakeDF(
        [('created_at', 'string')],
        {'created_at': '2021-05-01T10:00:00.000+03:00'},
    )

    result = _extractor().extract(
        _table(), _spark(df), last_point='2025-12-31 00:00:00.000000+00'
    )

    assert _agg_kind(df.aggs[0]) == 'max'  # no unix_micros wrapper
    assert df.filters[0].parts[2] == '2025-12-31 00:00:00.000000+00'
    assert result.last_point_value == '2021-05-01T10:00:00.000+03:00'
    assert result.write_mode == 'append'


def test_timestamp_iterate_column_uses_epoch_micros():
    df = _FakeDF(
        [('created_at', 'timestamp')],
        {'created_at': datetime(2026, 1, 2, tzinfo=timezone.utc)},
    )

    result = _extractor().extract(_table(), _spark(df), last_point=None)

    assert _agg_kind(df.aggs[0]) == 'unix_micros'
    assert result.last_point_value == '2026-01-02 00:00:00.000000+00'


def test_naive_mode_skips_epoch_conversion():
    df = _FakeDF(
        [('created_at', 'timestamp')],
        {'created_at': datetime(2026, 1, 2)},
    )

    result = _extractor().extract(
        _table(iterate_column_tz='naive'), _spark(df), last_point=None
    )

    assert _agg_kind(df.aggs[0]) == 'max'
    assert result.last_point_value == '2026-01-02 00:00:00.000000'


def test_detect_tz_aware_requires_all_columns_to_be_timestamps():
    extractor = _extractor()
    extractor._tz_columns = {'created_at'}

    assert extractor.detect_tz_aware(_table(), None) is True
    assert extractor.detect_tz_aware(
        _table(iterate_column=['created_at', 'updated_at']), None
    ) is False
    assert extractor.detect_tz_aware(_table(iterate_column='updated_at'), None) is False
