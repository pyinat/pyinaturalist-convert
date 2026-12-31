# ruff: noqa: F401
import sqlite3
from csv import DictReader, DictWriter
from logging import getLogger
from unittest.mock import patch

import pytest

from pyinaturalist_convert.constants import DWCA_TAXA_URL
from pyinaturalist_convert.dwca import (
    download_dwca_observations,
    download_dwca_taxa,
    load_dwca_observations,
    load_dwca_taxa,
)
from test.conftest import SAMPLE_DATA_DIR

CSV_DIR = SAMPLE_DATA_DIR / 'inaturalist-taxonomy.dwca'

logger = getLogger(__name__)


def test_load_observation_table(tmp_path):
    csv_path = SAMPLE_DATA_DIR / 'observations_dwca.csv'
    db_path = tmp_path / 'observations.db'
    load_dwca_observations(csv_path, db_path)
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute('SELECT * FROM observation ORDER BY id').fetchall()

    assert len(rows) == 50
    assert rows[0]['id'] == 38
    assert rows[0]['taxon_id'] == 47993
    assert rows[0]['geoprivacy'] == 'obscured'
    assert rows[0]['longitude'] == -122.2834661155
    # Fields that were previously missing from the DwC reverse lookup
    assert rows[0]['user_login'] == 'kueda'
    assert rows[0]['description'].startswith('I found this wasp')
    assert rows[0]['updated_at'] == '2021-07-28T04:07:34Z'


def test_load_observation_table__cleanup(tmp_path):
    """Geoprivacy and captive values should be translated into the same values used by the API.
    Empty captive values should be left as unknown (NULL).
    """
    information_withheld = [
        '',
        'Coordinate uncertainty increased to 28329m to protect threatened taxon',
        'Coordinates hidden at the request of the observer',
        '',
    ]
    captive = ['wild', 'captive', 'wild', '']

    # Use sample rows, with different combinations of values to translate
    with open(SAMPLE_DATA_DIR / 'observations_dwca.csv', encoding='utf-8') as f:
        reader = DictReader(f)
        fieldnames = reader.fieldnames
        rows = [next(reader) for _ in range(len(captive))]
    for row, withheld_value, captive_value in zip(
        rows, information_withheld, captive, strict=False
    ):
        row['informationWithheld'] = withheld_value
        row['captive'] = captive_value

    csv_path = tmp_path / 'observations.csv'
    with open(csv_path, 'w', encoding='utf-8', newline='') as f:
        writer = DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    db_path = tmp_path / 'observations.db'
    load_dwca_observations(csv_path, db_path)
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        results = {
            row['id']: (row['geoprivacy'], row['captive'])
            for row in conn.execute('SELECT * FROM observation').fetchall()
        }

    assert [results[int(row['id'])] for row in rows] == [
        ('open', False),
        ('obscured', True),
        ('private', False),
        ('open', None),
    ]


def test_load_taxon_table(tmp_path):
    """Parent taxon URLs should be converted to integer IDs, and missing or invalid values to NULL"""
    with open(CSV_DIR / 'taxa.csv', encoding='utf-8') as f:
        reader = DictReader(f)
        fieldnames = reader.fieldnames
        rows = list(reader)
    rows[0]['parentNameUsageID'] = ''
    rows[1]['parentNameUsageID'] = 'https://www.inaturalist.org/taxa/not_an_id'

    csv_path = tmp_path / 'taxa.csv'
    with open(csv_path, 'w', encoding='utf-8', newline='') as f:
        writer = DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    db_path = tmp_path / 'observations.db'
    load_dwca_taxa(csv_path, db_path)
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        results = {row['id']: row for row in conn.execute('SELECT * FROM taxon').fetchall()}

    assert len(results) == len(rows)
    assert results[1]['parent_id'] is None
    assert results[2]['parent_id'] is None
    assert results[3]['parent_id'] == 355675
    assert results[4]['parent_id'] == 3
    assert results[3]['name'] == 'Aves'
    assert results[3]['rank'] == 'class'
    assert results[3]['reference_url'].startswith('http://www.catalogueoflife.org/')


@pytest.mark.parametrize(
    'up_to_date, extracted, expect_download, expect_extract',
    [
        (True, True, False, False),
        (True, False, False, True),
        (False, True, True, True),
        (False, False, True, True),
    ],
    ids=['up_to_date', 'up_to_date_not_extracted', 'out_of_date', 'not_downloaded'],
)
def test_download_dwca_taxa(tmp_path, up_to_date, extracted, expect_download, expect_extract):
    """Archives should only be downloaded if out of date, and only extracted if needed"""
    dest_file = tmp_path / 'inaturalist-taxonomy.dwca.zip'
    extract_dir = tmp_path / 'inaturalist-taxonomy.dwca'
    if extracted:
        extract_dir.mkdir()

    with (
        patch('pyinaturalist_convert.dwca.check_download', return_value=up_to_date),
        patch('pyinaturalist_convert.dwca.download_file') as mock_download,
        patch('pyinaturalist_convert.dwca.unzip_progress') as mock_unzip,
    ):
        download_dwca_taxa(dest_dir=tmp_path)

    if expect_download:
        mock_download.assert_called_once_with(DWCA_TAXA_URL, dest_file)
    else:
        mock_download.assert_not_called()
    if expect_extract:
        mock_unzip.assert_called_once_with(dest_file, extract_dir)
    else:
        mock_unzip.assert_not_called()
