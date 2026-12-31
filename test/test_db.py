import sqlite3
from datetime import datetime
from pathlib import Path

import pytest
from pyinaturalist import (
    Annotation,
    Comment,
    ControlledTerm,
    ControlledTermValue,
    Identification,
    Observation,
    ObservationFieldValue,
    Photo,
    Taxon,
    User,
)

from alembic import command
from pyinaturalist_convert._models import DbTaxon
from pyinaturalist_convert.db import (
    create_table,
    create_tables,
    get_alembic_config,
    get_db_observations,
    get_db_taxa,
    migrate,
    save_observations,
    save_taxa,
)

TAXON_INDEXES = ['ix_taxon_name', 'ix_taxon_parent_id']
EXPECTED_TABLES = ['observation', 'observation_fts', 'photo', 'taxon', 'taxon_fts', 'user']
EXPECTED_TRIGGERS = [
    'observation_ad',
    'observation_ai',
    'observation_au',
    'taxon_ad',
    'taxon_ai',
    'taxon_au',
]


def _get_indexes(db_path, table_name):
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name=?", (table_name,)
    ).fetchall()
    conn.close()
    return sorted(r[0] for r in rows)


def _has_table(db_path, table_name):
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table_name,)
    ).fetchall()
    conn.close()
    return len(rows) > 0


def _get_triggers(db_path):
    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'").fetchall()
    return sorted(r[0] for r in rows)


def _assert_all_tables_exist(db_path):
    for table in EXPECTED_TABLES:
        assert _has_table(db_path, table), f"Table '{table}' not found"


def _assert_all_triggers_exist(db_path):
    triggers = set(_get_triggers(db_path))
    for trigger in EXPECTED_TRIGGERS:
        assert trigger in triggers, f"Trigger '{trigger}' not found"


@pytest.mark.parametrize(
    'first_indexes, second_indexes, expected_indexes',
    [
        (False, None, []),
        (True, None, TAXON_INDEXES),
        (False, True, TAXON_INDEXES),
        (True, True, TAXON_INDEXES),
    ],
)
def test_create_table(tmp_path, first_indexes, second_indexes, expected_indexes):
    """Test creating a table and/or indexes when table and indexes do and don't already exist"""
    db_path = tmp_path / 'test.db'
    create_table(DbTaxon, db_path, indexes=first_indexes)
    if second_indexes is not None:
        create_table(DbTaxon, db_path, indexes=second_indexes)
    assert _has_table(db_path, 'taxon')
    assert _get_indexes(db_path, 'taxon') == expected_indexes


def test_get_alembic_config__script_location(tmp_path):
    """Test that get_alembic_config() resolves a script_location containing env.py.

    This catches the bug where, when installed as a wheel, parent.parent resolves to
    site-packages/ and the alembic package directory is mistakenly used instead of the
    bundled migration scripts.
    """
    cfg = get_alembic_config(tmp_path / 'test.db')
    script_location = Path(cfg.get_main_option('script_location'))
    assert (script_location / 'env.py').is_file(), (
        f'script_location {script_location!r} does not contain env.py; '
        'alembic may be pointing at the wrong directory'
    )


def test_migrate(tmp_path):
    """Test that migrate() creates all expected tables and triggers"""
    db_path = tmp_path / 'test.db'
    migrate(db_path)
    _assert_all_tables_exist(db_path)
    _assert_all_triggers_exist(db_path)


def test_migrate__idempotent(tmp_path):
    """Test that calling migrate() multiple times does not raise and preserves the schema"""
    db_path = tmp_path / 'test.db'
    migrate(db_path)
    migrate(db_path)
    _assert_all_tables_exist(db_path)
    _assert_all_triggers_exist(db_path)


def test_migrate__pre_alembic_db(tmp_path):
    """Test that migrate() handles a DB at initial schema state with no alembic version tracking"""
    db_path = tmp_path / 'test.db'

    # Create a DB at the initial schema state (as if created by an old create_tables())
    alembic_cfg = get_alembic_config(db_path)
    command.upgrade(alembic_cfg, '1085cbe39943')
    with sqlite3.connect(db_path) as conn:
        conn.execute('DROP TABLE alembic_version')

    migrate(db_path)
    _assert_all_tables_exist(db_path)
    _assert_all_triggers_exist(db_path)


def test_migrate__downgrade_preserves_fts_tables(tmp_path):
    """Downgrading past the FTS migrations should drop their triggers, but not the
    taxon_fts/observation_fts tables themselves (they may not have been created by
    these migrations, e.g. if built manually via create_taxon_fts_table())"""
    db_path = tmp_path / 'test.db'
    migrate(db_path)

    alembic_cfg = get_alembic_config(db_path)
    command.downgrade(alembic_cfg, '486206627704')

    assert _has_table(db_path, 'taxon_fts')
    assert _has_table(db_path, 'observation_fts')
    assert not set(_get_triggers(db_path)) & set(EXPECTED_TRIGGERS)


def test_save_observations(tmp_path):
    db_path = tmp_path / 'observations.db'
    taxon = Taxon(id=1, name='test taxon', reference_url='https://google.com')
    user = User(id=1, login='test_user')
    annotation_1 = Annotation(
        controlled_attribute=ControlledTerm(id=1, label='term'),
        controlled_value=ControlledTermValue(id=2, label='value'),
    )
    annotation_2 = Annotation(
        controlled_attribute_id=1,
        controlled_value_id=2,
    )
    comment = Comment(
        id=1234,
        body='This is a test comment',
        created_at=datetime(2022, 2, 2),
        user=user,
    )
    identification = Identification(
        id=1234,
        body='This is a test ID comment',
        created_at=datetime(2022, 2, 2),
        user=user,
        taxon=taxon,
    )
    ofv = ObservationFieldValue(
        name='Magnification (Picture 1)',
        value=100,
    )
    obs_1 = Observation(
        id=1,
        annotations=[annotation_1, annotation_2],
        comments=[comment],
        identifications=[identification],
        identifications_count=1,
        license_code='CC-BY-NC',
        ofvs=[ofv],
        photos=[Photo(id=1, url='https://img_url')],
        place_ids=[1, 2, 3, 4],
        tags=['tag_1', 'tag_2'],
        taxon=taxon,
        user=user,
    )
    create_tables(db_path)
    save_observations([obs_1], db_path=db_path)

    results = get_db_observations(db_path)
    obs_2 = list(results)[0]
    assert obs_2.id == obs_1.id
    assert (
        obs_2.annotations[0].controlled_attribute.id == obs_2.annotations[0].controlled_attribute.id
    )
    assert obs_2.annotations[0].controlled_value.id == obs_2.annotations[0].controlled_value.id
    assert obs_2.annotations[0].term == obs_1.annotations[0].term
    assert obs_2.annotations[0].value == obs_1.annotations[0].value
    assert (
        obs_2.annotations[1].controlled_attribute.id == obs_1.annotations[1].controlled_attribute.id
    )
    assert obs_2.annotations[1].controlled_value.id == obs_1.annotations[1].controlled_value.id
    assert obs_2.comments[0].body == obs_1.comments[0].body
    assert obs_2.comments[0].user.login == obs_1.comments[0].user.login
    assert obs_2.identifications[0].created_at == obs_1.identifications[0].created_at
    assert obs_2.identifications[0].taxon.id == obs_1.identifications[0].taxon.id
    assert obs_2.identifications_count == obs_1.identifications_count
    assert obs_2.license_code == obs_1.license_code
    assert obs_2.ofvs[0].name == obs_1.ofvs[0].name
    assert obs_2.ofvs[0].value == obs_1.ofvs[0].value
    assert obs_2.photos[0].id == obs_1.photos[0].id
    assert obs_2.photos[0].url == obs_1.photos[0].url
    assert obs_2.place_ids == obs_1.place_ids
    assert obs_2.tags == obs_1.tags
    assert obs_2.taxon.id == obs_1.taxon.id
    assert obs_2.taxon.reference_url == obs_1.taxon.reference_url
    assert obs_2.user.id == obs_1.user.id

    results = get_db_observations(db_path, username='test_user', order_by_created=True)
    assert len(list(results)) == 1
    results = get_db_observations(db_path, username='nonexistent_user', limit=1)
    assert len(list(results)) == 0
    results = get_db_observations(
        db_path, username='nonexistent_user', limit=1, page=2, order_by_observed=True
    )
    assert len(list(results)) == 0


def test_save_taxa(tmp_path):
    db_path = tmp_path / 'observations.db'
    photos = [Photo(id=1, url='https://img_url_1'), Photo(id=2, url='https://img_url_2')]
    taxon_1 = Taxon(
        id=3,
        name='Aves',
        rank='class',
        preferred_common_name='Birds',
        default_photo=photos[0],
        taxon_photos=photos,
    )
    create_tables(db_path)
    save_taxa([taxon_1], db_path=db_path)

    results = get_db_taxa(db_path)
    taxon_2 = list(results)[0]
    assert taxon_2.id == taxon_1.id
    assert taxon_2.name == taxon_1.name
    assert taxon_2.rank == taxon_1.rank
    assert taxon_2.default_photo.url == taxon_1.default_photo.url

    urls = [p.url for p in taxon_1.taxon_photos]
    saved_urls = [p.url for p in taxon_2.taxon_photos]
    assert saved_urls == urls


def test_save_taxa__preserve_precomputed_cols(tmp_path):
    db_path = tmp_path / 'observations.db'
    taxon_2 = Taxon(
        id=4,
        name='Gruifomres',
        rank='order',
        preferred_common_name='Cranes, Rails, and Allies',
        complete_species_count=416,
        observations_count=None,
    )
    taxon_1 = Taxon(
        id=3,
        name='Aves',
        rank='class',
        preferred_common_name='Birds',
        complete_species_count=10672,
        observations_count=18017625,
        children=[taxon_2],
    )

    create_tables(db_path)
    save_taxa([taxon_1], db_path=db_path)
    with sqlite3.connect(db_path) as conn:
        conn.execute('UPDATE taxon SET observations_count_rg = observations_count')
        conn.execute('UPDATE taxon SET observations_count = NULL')

    # Save with updated values for precomputed columns
    taxon_1.complete_species_count = 1
    taxon_1.observations_count = 1
    taxon_2.complete_species_count = None
    taxon_2.observations_count = 218279
    save_taxa([taxon_1], db_path=db_path)

    # Only previously null values (taxon_2.observations_count) in DB should be updated
    results = list(get_db_taxa(db_path))
    assert results[0].complete_species_count == 10672
    assert results[0].observations_count == 18017625
    assert results[1].complete_species_count == 416
    assert results[1].observations_count == 218279


def test_save_taxa__partial(tmp_path):
    db_path = tmp_path / 'observations.db'
    taxon_1 = Taxon(
        id=3,
        name='Aves',
        rank='class',
        preferred_common_name='Birds',
        complete_species_count=10672,
        observations_count=18017625,
    )

    create_tables(db_path)
    save_taxa([taxon_1], db_path=db_path)

    # Save with updated values for precomputed columns
    taxon_1.preferred_common_name = 'updated!'
    taxon_1._partial = True
    save_taxa([taxon_1], db_path=db_path)

    # Only previously null values (taxon_2.observations_count) in DB should be updated
    results = list(get_db_taxa(db_path))
    assert results[0].preferred_common_name == 'Birds'
    assert results[0]._partial is False


@pytest.mark.parametrize(
    'ids, expected_ids',
    [(None, [1, 2, 3]), ([1, 3], [1, 3]), ([2], [2]), ([4], [])],
)
def test_get_db_observations__ids(tmp_path, ids, expected_ids):
    db_path = tmp_path / 'observations.db'
    create_tables(db_path)
    save_observations([Observation(id=i) for i in [1, 2, 3]], db_path=db_path)

    results = get_db_observations(db_path, ids=ids)
    assert sorted(obs.id for obs in results) == expected_ids


@pytest.mark.parametrize(
    'ids, accept_partial, expected_ids',
    [
        (None, True, [1, 2, 3]),
        (None, False, [1, 3]),
        ([1, 2], True, [1, 2]),
        ([1, 2], False, [1]),
        ([4], True, []),
    ],
)
def test_get_db_taxa__filters(tmp_path, ids, accept_partial, expected_ids):
    db_path = tmp_path / 'observations.db'
    create_tables(db_path)
    save_taxa(
        [Taxon(id=1, name='a'), Taxon(id=2, name='b', partial=True), Taxon(id=3, name='c')],
        db_path=db_path,
    )

    results = get_db_taxa(db_path, ids=ids, accept_partial=accept_partial)
    assert sorted(taxon.id for taxon in results) == expected_ids
