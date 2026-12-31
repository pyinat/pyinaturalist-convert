import sqlite3

import pytest

from pyinaturalist_convert.sqlite import load_table


@pytest.mark.parametrize('fast', [False, True], ids=['default', 'fast'])
def test_load_table__no_column_map(tmp_path, fast):
    """Without a column map, CSV column names and file name should be used as-is, and empty values
    should be stored as NULL
    """
    csv_path = tmp_path / 'my_taxa.csv'
    csv_path.write_text('id,name,rank\n1,Animalia,kingdom\n2,Chordata,\n')
    db_path = tmp_path / 'test.db'

    load_table(csv_path, db_path, fast=fast)

    with sqlite3.connect(db_path) as conn:
        columns = [row[1] for row in conn.execute('PRAGMA table_info(my_taxa)')]
        rows = conn.execute('SELECT id, name, rank FROM my_taxa ORDER BY id').fetchall()

    assert columns == ['id', 'name', 'rank']
    assert rows == [(1, 'Animalia', 'kingdom'), (2, 'Chordata', None)]
