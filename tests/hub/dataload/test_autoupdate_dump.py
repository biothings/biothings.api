import logging
import os
import time
from io import BytesIO
from unittest.mock import Mock

import pytest
from requests import Response

from biothings.hub.autoupdate.dumper import BiothingsDumper
from biothings.hub.dataload.dumper import DumperException


@pytest.mark.parametrize(
    "headers, expected_mtime, invalid_header",
    [
        ({"x-amz-meta-lastmodified": "200"}, 201, None),
        ({"last-modified": "Thu, 01 Jan 1970 00:05:00 GMT"}, 301, None),
        ({"Last-Modified": "Thu, 01 Jan 1970 00:05:00 -0000"}, 301, None),
        ({"x-amz-meta-lastmodified": "200", "Last-Modified": "Thu, 01 Jan 1970 00:05:00 GMT"}, 201, None),
        ({}, None, None),
        ({"Last-Modified": "unknown"}, None, "Last-Modified"),
        ({"Last-Modified": ""}, None, "Last-Modified"),
        ({"x-amz-meta-lastmodified": "unknown"}, None, "x-amz-meta-lastmodified"),
        (
            {"x-amz-meta-lastmodified": "", "Last-Modified": "Thu, 01 Jan 1970 00:05:00 GMT"},
            301,
            "x-amz-meta-lastmodified",
        ),
    ],
)
def test_anonymous_download_preserves_remote_mtime(tmp_path, caplog, headers, expected_mtime, invalid_header):
    response = Response()
    response.status_code = 200
    response.headers.update(headers)
    response.raw = BytesIO(b"synthetic response")
    localfile = tmp_path / "download.txt"

    dumper = BiothingsDumper()
    dumper.client = Mock(get=Mock(return_value=response))
    dumper.logger = logging.getLogger(__name__)
    started = time.time()
    result = dumper.download("https://download.invalid/test.txt", localfile)

    assert result is response
    assert localfile.read_text() == "synthetic response"
    if expected_mtime is None:
        assert started - 1 <= localfile.stat().st_mtime <= time.time() + 1
    else:
        assert localfile.stat().st_mtime == expected_mtime
    if invalid_header is not None:
        assert any(invalid_header in record.message and record.levelno == logging.WARNING for record in caplog.records)


@pytest.mark.parametrize("status", [404, 503])
def test_anonymous_download_preserves_http_error_handling(tmp_path, status):
    class OptionalFileDumper(BiothingsDumper):
        IGNORE_HTTP_CODE = [404]

    response = Response()
    response.status_code = status
    response.headers["x-amz-meta-lastmodified"] = "200"
    localfile = tmp_path / "download.txt"
    localfile.write_text("existing download")
    os.utime(localfile, (100, 100))

    dumper = OptionalFileDumper()
    dumper.client = Mock(get=Mock(return_value=response))
    dumper.logger = logging.getLogger(__name__)
    url = "https://download.invalid/test.txt"

    if status == 404:
        assert dumper.download(url, localfile) is None
    else:
        with pytest.raises(DumperException, match="status: 503"):
            dumper.download(url, localfile)
    assert localfile.read_text() == "existing download"
    assert localfile.stat().st_mtime == 100
