from csv import DictReader
from datetime import datetime
from unittest.mock import Mock

import pytest
from pyinaturalist import Observation, Taxon, User
from requests import Response

from pyinaturalist_convert.converters import (
    _strip_tzinfo,
    export,
    read,
    to_csv,
    to_dataframe,
    to_dataset,
    to_dicts,
    to_observations,
    to_taxa,
)
from pyinaturalist_convert.db import create_tables, save_observations
from pyinaturalist_convert.dwc import to_dwc
from pyinaturalist_convert.geojson import to_geojson
from pyinaturalist_convert.gpx import to_gpx
from test.conftest import SAMPLE_DATA_DIR, load_sample_data


@pytest.mark.parametrize('file_type', ['.csv', '_export.csv', '.feather', '.parquet', '.hdf'])
def test_read_formats(file_type):
    filename = SAMPLE_DATA_DIR / f'observations{file_type}'
    observations = read(filename)
    obs = observations[0]
    assert isinstance(obs, Observation)
    assert isinstance(obs.id, int)
    assert isinstance(obs.created_at, datetime)
    assert isinstance(obs.taxon, Taxon)
    assert isinstance(obs.user, User)


def _sample_observations():
    return Observation.from_json_list(load_sample_data('observation.json'))


@pytest.mark.parametrize(
    'get_input',
    [
        lambda: load_sample_data('observation.json'),
        lambda: load_sample_data('observation.json')['results'],
        lambda: load_sample_data('observation.json')['results'][0],
        lambda: Mock(spec=Response, **{'json.return_value': load_sample_data('observation.json')}),
        lambda: _sample_observations()[0],
        lambda: _sample_observations(),
        lambda: to_dataframe(_sample_observations()),
        lambda: to_dataset(_sample_observations()),
    ],
    ids=[
        'response_json',
        'list_of_dicts',
        'dict',
        'response',
        'observation',
        'list_of_observations',
        'dataframe',
        'dataset',
    ],
)
def test_to_observations(get_input):
    observations = list(to_observations(get_input()))
    assert len(observations) == 1
    obs = observations[0]
    assert isinstance(obs, Observation)
    assert obs.id == 45524803
    assert obs.taxon.id == 48978
    assert obs.location == (32.8430971478, -117.2815829044)


@pytest.mark.parametrize(
    'value',
    [None, [], {}, {'results': []}, {'total_results': 0, 'results': []}],
    ids=['none', 'list', 'dict', 'response_json', 'response_json_with_total'],
)
def test_to_observations__empty(value):
    assert list(to_observations(value)) == []
    assert list(to_dicts(value)) == []


def test_to_taxa():
    taxa = list(to_taxa(load_sample_data('get_taxa_by_id.json')))
    assert len(taxa) == 1
    assert isinstance(taxa[0], Taxon)
    assert taxa[0].id == 48978
    assert taxa[0].name == 'Dirona picta'


def test_read__dwc(tmp_path):
    dwc_path = tmp_path / 'observations.dwc'
    observation = load_sample_data('observation.json')['results'][0]
    to_dwc(observation, dwc_path)

    observations = read(dwc_path)
    assert len(observations) == 1
    assert isinstance(observations[0], Observation)
    assert observations[0].id == 45524803


def test_read__geojson(tmp_path):
    geojson_path = tmp_path / 'observations.geojson'
    observation = load_sample_data('observation.json')
    to_geojson(observation, geojson_path)

    observations = read(geojson_path)
    assert len(observations) == 1
    obs = observations[0]
    assert isinstance(obs, Observation)
    assert obs.id == 45524803
    assert obs.location == (32.843097, -117.281583)


def test_read__gpx(tmp_path):
    gpx_path = tmp_path / 'observations.gpx'
    obs = Observation.from_json_file(SAMPLE_DATA_DIR / 'observation.json')[0]
    to_gpx([obs], gpx_path)

    observations = read(gpx_path)
    assert len(observations) == 1
    result = observations[0]
    assert isinstance(result, Observation)
    assert result.location == (32.8430971478, -117.2815829044)


def test_read__sqlite(tmp_path):
    db_path = tmp_path / 'observations.db'
    obs = Observation.from_json_file(SAMPLE_DATA_DIR / 'observation.json')
    create_tables(db_path)
    save_observations(obs, db_path)

    observations = read(db_path)
    assert len(observations) == 1
    assert isinstance(observations[0], Observation)
    assert observations[0].id == 45524803


@pytest.mark.parametrize(
    'ext', ['csv', 'db', 'dwc', 'feather', 'geojson', 'gpx', 'json', 'parquet', 'sqlite', 'xlsx']
)
def test_export(tmp_path, ext):
    observations = Observation.from_json_list(load_sample_data('observation.json'))
    file_path = tmp_path / f'observations.{ext}'
    export(observations, file_path)
    result = read(file_path)
    assert len(result) >= 1
    assert isinstance(result[0], Observation)


def test_export__unsupported_format(tmp_path):
    observations = load_sample_data('observation.json')
    with pytest.raises(ValueError, match='File format not supported: txt'):
        export(observations, tmp_path / 'observations.txt')


def test_strip_tzinfo():
    observations = Observation.from_json_list(load_sample_data('observations.json'))
    dataset = to_dataset(observations)
    # Confirm datetime columns are tz-aware before stripping
    assert dataset['created_at'][0].tzinfo is not None

    _strip_tzinfo(dataset)
    assert all(v.tzinfo is None for v in dataset['created_at'])
    assert all(v.tzinfo is None for v in dataset['observed_on'])
    assert all(v.tzinfo is None for v in dataset['updated_at'])


def test_to_dataset():
    observations = Observation.from_json_list(load_sample_data('observations.json'))
    dataset = to_dataset(observations)
    assert all(isinstance(i, int) for i in dataset['id'])
    assert all(isinstance(i, int) for i in dataset['taxon.id'])
    assert all(isinstance(i, datetime) for i in dataset['created_at'])
    assert isinstance(dataset['location'][0][0], float)


def test_to_dataframe():
    observations = Observation.from_json_list(load_sample_data('observations.json'))
    df = to_dataframe(observations)

    assert df['id'][0] == 117511016
    assert df['taxon.id'][0] == 48662
    assert df['annotations'][0][0] == {'Life Stage': 'Adult'}
    assert df['annotations'][0][1] == {'17': 18}
    assert df['comments'][0] == []
    assert df['identifications'][0] == [{'261377245': 48662}]
    assert df['photos'][0][0]['198465145'].startswith(
        'https://inaturalist-open-data.s3.amazonaws.com'
    )
    assert df['photo_url'][0].startswith('https://inaturalist-open-data.s3.amazonaws.com')
    assert df['sounds'][0][0]['263113'].startswith('https://static.inaturalist.org')
    assert df['sound_url'][0].startswith('https://static.inaturalist.org')


def test_to_csv(tmp_path):
    observations = Observation.from_json_list(load_sample_data('observations.json'))
    filename = tmp_path / 'observations.csv'
    to_csv(observations, filename)

    with open(filename) as f:
        reader = DictReader(f)
        row = next(reader)

    assert row['id'] == '117511016'
    assert row['taxon.id'] == '48662'
    assert row['created_at'] == '2022-05-17 17:09:56-05:00'
