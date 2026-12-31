import os
import tarfile
from contextlib import nullcontext
from datetime import datetime, timezone
from shutil import which
from subprocess import CompletedProcess
from unittest.mock import MagicMock, Mock, patch
from zipfile import ZipFile

import pytest

from pyinaturalist_convert.download import (
    ParallelMultiProgress,
    _count_lines,
    _count_lines_polars,
    _count_lines_wc,
    check_download,
    count_lines,
    download_file,
    untar_progress,
    unzip_progress,
)
from test.conftest import SAMPLE_DATA_DIR

try:
    import polars  # noqa: F401

    HAS_POLARS = True
except ImportError:
    HAS_POLARS = False

HAS_WC = which('wc') is not None

CSV_FILE = SAMPLE_DATA_DIR / 'observations.csv'


def test_count_lines_python():
    assert _count_lines(CSV_FILE) == 51


@pytest.mark.skipif(not HAS_POLARS, reason='polars not installed')
def test_count_lines_polars():
    assert _count_lines_polars(CSV_FILE) == 51


@pytest.mark.skipif(not HAS_WC, reason='wc not available')
def test_count_lines_wc():
    assert _count_lines_wc(CSV_FILE) == 51


@pytest.mark.skipif(not HAS_WC, reason='wc not available')
def test_count_lines_wc__empty_file(tmp_path):
    p = tmp_path / 'empty.csv'
    p.write_text('')
    assert _count_lines_wc(p) == 0


def test_count_lines_wc__error():
    mock_result = CompletedProcess(args=[], returncode=1, stdout='unparsable output', stderr='')
    with patch('pyinaturalist_convert.download.subprocess.run', return_value=mock_result):
        assert _count_lines_wc('fake_file.csv') == 0


@pytest.mark.skipif(not HAS_WC, reason='wc not available')
def test_count_lines__uses_wc():
    with patch('pyinaturalist_convert.download._count_lines_polars') as mock_polars:
        assert count_lines(CSV_FILE) == 51
    mock_polars.assert_not_called()


@pytest.mark.parametrize('has_polars', [True, False], ids=['polars', 'python'])
def test_count_lines__without_wc(has_polars):
    if has_polars and not HAS_POLARS:
        pytest.skip('polars not installed')
    polars_patch = (
        nullcontext()
        if has_polars
        else patch('pyinaturalist_convert.download._count_lines_polars', side_effect=ImportError)
    )
    with patch('pyinaturalist_convert.download.which', return_value=None), polars_patch:
        assert count_lines(CSV_FILE) == 51


# Local file timestamp used for comparisons with remote timestamps
LOCAL_MTIME = datetime(2025, 6, 15, tzinfo=timezone.utc)


@pytest.fixture
def local_file(tmp_path):
    path = tmp_path / 'archive.zip'
    path.write_text('')
    os.utime(path, (LOCAL_MTIME.timestamp(), LOCAL_MTIME.timestamp()))
    return path


@pytest.mark.parametrize(
    'last_modified, expected',
    [
        ('Sun, 01 Jun 2025 00:00:00 GMT', True),
        ('Tue, 01 Jul 2025 00:00:00 GMT', False),
        # No timezone; should be treated as UTC
        ('Sun, 01 Jun 2025 00:00:00 -0000', True),
        ('Tue, 01 Jul 2025 00:00:00 -0000', False),
        ('not a date', False),
        (None, False),
    ],
    ids=['older', 'newer', 'older_naive', 'newer_naive', 'invalid', 'missing'],
)
def test_check_download__url(local_file, last_modified, expected):
    headers = {'Last-Modified': last_modified} if last_modified else {}
    with patch('pyinaturalist_convert.download.requests.head', return_value=Mock(headers=headers)):
        assert check_download(local_file, url='https://example.com/archive.zip') is expected


@pytest.mark.parametrize(
    'remote_mtime, expected',
    [
        (datetime(2025, 6, 1, tzinfo=timezone.utc), True),
        (datetime(2025, 7, 1, tzinfo=timezone.utc), False),
    ],
    ids=['older', 'newer'],
)
def test_check_download__s3(local_file, remote_mtime, expected):
    s3_client = Mock(**{'head_object.return_value': {'LastModified': remote_mtime}})
    with patch('pyinaturalist_convert.download._get_s3_client', return_value=s3_client):
        result = check_download(local_file, bucket='bucket', key='archive.zip', release_interval=30)
    assert result is expected


def test_check_download__file_not_found(tmp_path):
    with patch('pyinaturalist_convert.download.requests.head') as mock_head:
        assert check_download(tmp_path / 'archive.zip', url='https://example.com') is False
    mock_head.assert_not_called()


def test_untar_progress__flattens_subdirectories(tmp_path):
    src_dir = tmp_path / 'src' / 'archive-20250601' / 'nested'
    src_dir.mkdir(parents=True)
    (src_dir / 'observations.csv').write_text('id\n1\n')
    (src_dir.parent / 'taxa.csv').write_text('id\n2\n')
    archive_path = tmp_path / 'archive.tar.gz'
    with tarfile.open(archive_path, 'w:gz') as archive:
        archive.add(tmp_path / 'src' / 'archive-20250601', arcname='archive-20250601')

    dest_dir = tmp_path / 'dest'
    untar_progress(archive_path, dest_dir)

    assert sorted(p.name for p in dest_dir.iterdir()) == ['observations.csv', 'taxa.csv']
    assert (dest_dir / 'observations.csv').read_text() == 'id\n1\n'


def test_unzip_progress(tmp_path):
    archive_path = tmp_path / 'archive.zip'
    with ZipFile(archive_path, 'w') as archive:
        archive.writestr('observations.csv', 'id\n1\n')
        archive.writestr('taxa.csv', 'id\n2\n')

    dest_dir = tmp_path / 'dest'
    unzip_progress(archive_path, dest_dir)

    assert sorted(p.name for p in dest_dir.iterdir()) == ['observations.csv', 'taxa.csv']
    assert (dest_dir / 'observations.csv').read_text() == 'id\n1\n'
    assert (dest_dir / 'taxa.csv').read_text() == 'id\n2\n'


def test_download_file(tmp_path):
    """Streamed chunks should be written to the destination file, skipping empty keep-alive chunks"""
    chunks = [b'abc', b'', b'def']
    mock_response = MagicMock()
    mock_response.__enter__.return_value.iter_content.return_value = chunks
    dest_file = tmp_path / 'archive.zip'

    with (
        patch(
            'pyinaturalist_convert.download.requests.head',
            return_value=Mock(headers={'Content-Length': '6'}),
        ),
        patch('pyinaturalist_convert.download.requests.get', return_value=mock_response) as get,
    ):
        download_file('https://example.com/archive.zip', dest_file)

    get.assert_called_once_with('https://example.com/archive.zip', stream=True)
    assert dest_file.read_bytes() == b'abcdef'


def test_parallel_multi_progress():
    """Jobs should be tracked until complete, and progress should count toward the overall total"""
    with ParallelMultiProgress(total=5) as progress:
        progress.start_job('job_1', total=2)
        progress.start_job('job_2', total=3)
        assert set(progress.job_names) == {'job_1', 'job_2'}

        progress.advance('job_1', 1)
        progress.advance('job_2', 3)
        assert set(progress.job_names) == {'job_1'}

        progress.advance('job_1', 1)
        assert set(progress.job_names) == set()
        assert progress.total_progress.tasks[0].completed == 5
