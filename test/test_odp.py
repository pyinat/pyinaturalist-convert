import sqlite3
from unittest.mock import patch

from pyinaturalist_convert.db import get_db_taxa
from pyinaturalist_convert.odp import load_odp_tables, load_odp_taxa
from test.conftest import SAMPLE_DATA_DIR


@patch('pyinaturalist_convert.odp.download_s3_file')
@patch('pyinaturalist_convert.odp.untar_progress')
def test_load_odp_tables(untar_progress, download_s3_file, tmp_path):
    db_path = tmp_path / 'observations.db'
    load_odp_tables(SAMPLE_DATA_DIR, db_path)
    with sqlite3.connect(db_path) as conn:
        assert conn.execute('SELECT COUNT(*) FROM observation').fetchone()[0] == 50
        assert conn.execute('SELECT COUNT(*) FROM photo').fetchone()[0] == 50
        assert conn.execute('SELECT COUNT(*) FROM taxon').fetchone()[0] == 50
        assert conn.execute('SELECT COUNT(*) FROM user').fetchone()[0] == 50


def test_load_odp_taxa__ancestor_ids(tmp_path):
    db_path = tmp_path / 'observations.db'
    load_odp_taxa(SAMPLE_DATA_DIR / 'inaturalist-open-data' / 'taxa.csv', db_path)

    taxon = next(get_db_taxa(db_path, ids=[28799]))
    assert taxon.ancestor_ids == [48460, 1, 2, 355675, 26036, 26172, 85553, 26504, 797518, 91689]
