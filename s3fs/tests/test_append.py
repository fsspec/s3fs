from unittest.mock import MagicMock

import pytest

from s3fs import S3FileSystem
from s3fs.core import S3File


@pytest.mark.parametrize(
    "size",
    [5 * 2**20, 5 * 2**30, 5 * 2**30 + 1, 10 * 2**30, 10 * 2**30 + 1],
)
def test_append_copy_part_sizes(monkeypatch, size):
    fs = S3FileSystem(anon=True, skip_instance_cache=True)
    monkeypatch.setattr(fs, "exists", lambda path: True)
    copied = []

    def call_s3(method, *args, **kwargs):
        if method == "head_object":
            return {"ContentLength": size, "ETag": '"original"'}
        if method == "create_multipart_upload":
            return {"UploadId": "upload"}
        if method == "upload_part_copy":
            if size > S3File.part_max:
                assert kwargs["CopySourceIfMatch"] == '"original"'
            else:
                assert "CopySourceIfMatch" not in kwargs
            byte_range = kwargs.get("CopySourceRange", f"bytes=0-{size - 1}")
            start, end = map(int, byte_range.removeprefix("bytes=").split("-"))
            assert start == sum(copied)
            length = end - start + 1
            assert S3File.part_min <= length <= S3File.part_max
            copied.append(length)
            assert kwargs["PartNumber"] == len(copied)
            return {"CopyPartResult": {"ETag": f"copy-{len(copied)}"}}
        if method == "upload_part":
            assert sum(copied) == size
            assert kwargs["PartNumber"] == len(copied) + 1
            assert kwargs["Body"] == b"tail"
            return {"ETag": "tail"}
        if method == "complete_multipart_upload":
            assert kwargs["MultipartUpload"]["Parts"] == [
                *(
                    {"PartNumber": i, "ETag": f"copy-{i}"}
                    for i in range(1, len(copied) + 1)
                ),
                {"PartNumber": len(copied) + 1, "ETag": "tail"},
            ]
            return {}
        pytest.fail(f"Unexpected S3 operation: {method}")

    calls = MagicMock(side_effect=call_s3)
    monkeypatch.setattr(fs, "call_s3", calls)
    with fs.open("bucket/key", "ab") as f:
        f.write(b"tail")
        assert f.tell() == size + 4
    assert sum(copied) == size
    assert copied
    assert calls.call_args_list[-1].args[0] == "complete_multipart_upload"


def test_append_source_replaced_between_parts(monkeypatch):
    fs = S3FileSystem(anon=True, skip_instance_cache=True)
    monkeypatch.setattr(fs, "exists", lambda path: True)
    abort = MagicMock()
    monkeypatch.setattr(fs, "abort_mpu", abort)
    etag = '"original"'

    def call_s3(method, *args, **kwargs):
        nonlocal etag
        if method == "head_object":
            return {"ContentLength": S3File.part_max + 1, "ETag": etag}
        if method == "create_multipart_upload":
            return {"UploadId": "upload"}
        if method == "upload_part_copy":
            if kwargs.get("CopySourceIfMatch") not in (None, etag):
                assert kwargs["PartNumber"] == 2
                raise OSError("PreconditionFailed")
            etag = '"replacement"'
            return {"CopyPartResult": {"ETag": "copy"}}
        pytest.fail(f"Unexpected S3 operation: {method}")

    monkeypatch.setattr(fs, "call_s3", call_s3)
    with pytest.raises(OSError, match="PreconditionFailed"):
        with fs.open("bucket/key", "ab") as f:
            f.write(b"tail")
    abort.assert_called_once_with("bucket", "key", "upload")
