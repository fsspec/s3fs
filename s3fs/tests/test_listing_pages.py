from unittest.mock import AsyncMock

import pytest

from s3fs import S3FileSystem


@pytest.mark.parametrize("versions", [False, True])
def test_ls_page_size(versions):
    fs = S3FileSystem(version_aware=versions, skip_instance_cache=True)
    entries = "Versions" if versions else "Contents"
    first = {"IsTruncated": True, "CommonPrefixes": [{"Prefix": "dir/"}]}
    item = {"Key": "file", "Size": 1}
    if versions:
        first.update(NextKeyMarker="dir/", NextVersionIdMarker="v1")
        item["VersionId"] = "v2"
    else:
        first["NextContinuationToken"] = "next"
    fs._call_s3 = AsyncMock(side_effect=[first, {entries: [item]}])

    expected = ["bucket/dir", "bucket/file?versionId=v2" if versions else "bucket/file"]
    assert fs.ls("bucket", versions=versions, page_size=1) == expected
    first_call, second_call = fs._call_s3.await_args_list
    assert first_call.kwargs["MaxKeys"] == second_call.kwargs["MaxKeys"] == 1
    if versions:
        assert second_call.kwargs["KeyMarker"] == "dir/"
        assert second_call.kwargs["VersionIdMarker"] == "v1"
    else:
        assert second_call.kwargs["ContinuationToken"] == "next"
        assert fs.ls("bucket") == expected
        assert fs._call_s3.await_count == 2


def test_ls_page_size_file_fallback():
    fs = S3FileSystem(skip_instance_cache=True)
    fs._call_s3 = AsyncMock(
        side_effect=[{}, {"Contents": [{"Key": "file", "Size": 1}]}]
    )
    assert fs.ls("bucket/file", page_size=5) == ["bucket/file"]
    assert [c.kwargs["MaxKeys"] for c in fs._call_s3.await_args_list] == [5, 5]


@pytest.mark.parametrize("size", [0, -1, 1001, True, 1.5])
def test_ls_invalid_page_size(size):
    fs = S3FileSystem(skip_instance_cache=True)
    fs._call_s3 = AsyncMock()
    with pytest.raises(ValueError, match="page_size"):
        fs.ls("bucket", page_size=size)
    fs._call_s3.assert_not_awaited()
