import sqlite3
from csv import DictReader
from logging import getLogger

import pytest

from pyinaturalist_convert.dwca import load_dwca_taxa
from pyinaturalist_convert.sqlite import load_table
from pyinaturalist_convert.taxonomy import (
    aggregate_taxon_db,
    get_observation_taxon_counts,
    update_taxon_agg,
)
from test.conftest import SAMPLE_DATA_DIR

CSV_DIR = SAMPLE_DATA_DIR / 'inaturalist-taxonomy.dwca'
TAXON_CSV_PATH = SAMPLE_DATA_DIR / 'taxon_aggregates.csv'
COMMON_NAMES_PATH = SAMPLE_DATA_DIR / 'taxon_common_names.csv'

logger = getLogger(__name__)


def _load_taxa(db_path):
    load_dwca_taxa(
        csv_path=TAXON_CSV_PATH,
        db_path=db_path,
        column_map={
            'id': 'id',
            'parent_id': 'parent_id',
            'name': 'name',
            'rank': 'rank',
            'count': 'observations_count_rg',
        },
    )


def _load_observations(db_path):
    """Observation table with just taxon IDs to count"""
    load_table(
        csv_path=TAXON_CSV_PATH,
        db_path=db_path,
        table_name='observation',
        column_map={'id': 'taxon_id'},
    )


def _get_expected_counts() -> tuple[dict[int, int], dict[int, int]]:
    with open(TAXON_CSV_PATH) as f:
        rows = list(DictReader(f))
    expected_counts = {int(row['id']): int(row['expected_count']) for row in rows}
    expected_leaf_taxa = {int(row['id']): int(row['expected_leaf_taxa']) for row in rows}
    return expected_counts, expected_leaf_taxa


def _get_taxon_rows(db_path) -> dict[int, sqlite3.Row]:
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        return {row['id']: row for row in conn.execute('SELECT * FROM taxon').fetchall()}


@pytest.mark.parametrize('parallel', [False, True], ids=['sequential', 'parallel'])
def test_aggregate_taxon_db(tmp_path, monkeypatch, parallel):
    db_path = tmp_path / 'observations.db'
    counts_path = tmp_path / 'taxon_counts.parquet'
    expected_counts, expected_leaf_taxa = _get_expected_counts()
    _load_taxa(db_path)
    _load_observations(db_path)

    # Force every level to be split into multiple chunks and processed in worker processes
    if parallel:
        monkeypatch.setattr('pyinaturalist_convert.taxonomy.PARALLEL_THRESHOLD', 1)
        monkeypatch.setattr('pyinaturalist_convert.taxonomy.CHUNK_SIZE', 2)

    aggregate_taxon_db(
        db_path,
        backup_path=counts_path,
        common_names_path=COMMON_NAMES_PATH,
        max_workers=2,
    )

    # Get and compare results
    rows = _get_taxon_rows(db_path)
    assert {k: row['observations_count_rg'] for k, row in rows.items()} == expected_counts
    assert {k: row['leaf_taxa_count'] for k, row in rows.items()} == expected_leaf_taxa
    assert rows[101]['preferred_common_name'] == 'test_kingdom_1'
    assert counts_path.is_file()


def test_aggregate_taxon_db__error(tmp_path):
    """Errors during aggregation should be raised, not suppressed"""
    db_path = tmp_path / 'observations.db'
    _load_taxa(db_path)

    with pytest.raises(sqlite3.OperationalError, match='no such table: observation'):
        aggregate_taxon_db(
            db_path,
            backup_path=tmp_path / 'taxon_counts.parquet',
            common_names_path=COMMON_NAMES_PATH,
            progress_bars=False,
        )


def test_aggregate_taxon_db__no_common_names(tmp_path):
    """A missing common names file should not prevent aggregation"""
    db_path = tmp_path / 'observations.db'
    expected_counts, _ = _get_expected_counts()
    _load_taxa(db_path)
    _load_observations(db_path)

    aggregate_taxon_db(
        db_path,
        backup_path=tmp_path / 'taxon_counts.parquet',
        common_names_path=tmp_path / 'nonexistent.csv',
        progress_bars=False,
    )

    rows = _get_taxon_rows(db_path)
    assert {k: row['observations_count_rg'] for k, row in rows.items()} == expected_counts
    assert all(row['preferred_common_name'] is None for row in rows.values())


def test_get_observation_taxon_counts__db_not_found(tmp_path):
    assert get_observation_taxon_counts(tmp_path / 'nonexistent.db') == {}


def test_update_taxon_agg(tmp_path):
    """Aggregate values computed for one database should be applied to another database with the
    same taxa
    """
    agg_db_path = tmp_path / 'aggregated.db'
    db_path = tmp_path / 'observations.db'
    counts_path = tmp_path / 'taxon_counts.parquet'
    expected_counts, expected_leaf_taxa = _get_expected_counts()

    _load_taxa(agg_db_path)
    _load_observations(agg_db_path)
    aggregate_taxon_db(
        agg_db_path,
        backup_path=counts_path,
        common_names_path=COMMON_NAMES_PATH,
        progress_bars=False,
    )
    _load_taxa(db_path)

    update_taxon_agg(db_path, counts_path)

    rows = _get_taxon_rows(db_path)
    agg_rows = _get_taxon_rows(agg_db_path)
    assert {k: row['observations_count_rg'] for k, row in rows.items()} == expected_counts
    assert {k: row['leaf_taxa_count'] for k, row in rows.items()} == expected_leaf_taxa
    for col in ['ancestor_ids', 'child_ids', 'iconic_taxon_id', 'preferred_common_name']:
        assert {k: row[col] for k, row in rows.items()} == {
            k: row[col] for k, row in agg_rows.items()
        }
    # Columns not included in aggregate values should be preserved
    assert {k: row['name'] for k, row in rows.items()} == {
        k: row['name'] for k, row in agg_rows.items()
    }
    # Backup should be removed after a successful write
    assert not (tmp_path / 'taxa_backup.csv').exists()


def test_update_taxon_agg__write_error(tmp_path):
    """If writing to the database fails, a CSV backup of the updated taxa should be kept"""
    import polars as pl

    db_path = tmp_path / 'observations.db'
    agg_path = tmp_path / 'taxon_counts.parquet'
    expected_counts, _ = _get_expected_counts()
    _load_taxa(db_path)

    # An aggregate column that doesn't exist in the taxon table will cause the insert to fail
    agg_values = pl.DataFrame(
        {'id': list(expected_counts), 'not_a_column': [1] * len(expected_counts)}
    )
    agg_values.write_parquet(agg_path)

    update_taxon_agg(db_path, agg_path)

    backup_path = tmp_path / 'taxa_backup.csv'
    assert backup_path.is_file()
    with open(backup_path) as f:
        backup_rows = list(DictReader(f))
    assert {int(row['id']) for row in backup_rows} == set(expected_counts)
    assert all(row['not_a_column'] == '1' for row in backup_rows)
