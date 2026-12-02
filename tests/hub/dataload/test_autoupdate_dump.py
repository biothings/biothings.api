import os

import pytest
from requests import Response
from requests.structures import CaseInsensitiveDict

from biothings.hub.autoupdate.dumper import BiothingsDumper
from biothings.hub.dataload.dumper import HTTPDumper


@pytest.mark.parametrize(
    "headers, expected_mtime",
    [
        ({"x-amz-meta-lastmodified": "200"}, 201),
        ({"last-modified": "Thu, 01 Jan 1970 00:05:00 GMT"}, 301),
        ({"x-amz-meta-lastmodified": "200", "Last-Modified": "Thu, 01 Jan 1970 00:05:00 GMT"}, 201),
        ({}, 100),
    ],
)
def test_anonymous_download_preserves_remote_mtime(tmp_path, monkeypatch, headers, expected_mtime):
    response = Response()
    response.headers = CaseInsensitiveDict(headers)
    localfile = tmp_path / "download.txt"

    def download(self, remoteurl, path, *, headers):
        path.write_text("synthetic response")
        os.utime(path, (100, 100))
        return response

    monkeypatch.setattr(HTTPDumper, "download", download)
    dumper = BiothingsDumper()
    result = dumper.anonymous_download("https://download.invalid/test.txt", localfile)

    assert result is response
    assert localfile.read_text() == "synthetic response"
    assert localfile.stat().st_mtime == expected_mtime
