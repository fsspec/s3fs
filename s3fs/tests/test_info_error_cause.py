import asyncio

import pytest
from botocore.exceptions import ClientError

from s3fs import S3FileSystem
from s3fs.errors import translate_boto_error


def _client_error(code, message, operation):
    return ClientError({"Error": {"Code": code, "Message": message}}, operation)


def test_info_missing_key_preserves_client_error_cause(monkeypatch):
    fs = S3FileSystem(asynchronous=True, skip_instance_cache=True)
    head_err = _client_error("404", "Not Found", "HeadObject")

    async def call_s3(method, *args, **kwargs):
        if method == "head_object":
            raise translate_boto_error(head_err)
        if method == "list_objects_v2":
            return {"KeyCount": 0}
        raise AssertionError(f"Unexpected S3 call: {method}")

    monkeypatch.setattr(fs, "_call_s3", call_s3)

    with pytest.raises(FileNotFoundError, match=r"^bucket/missing$") as exc:
        asyncio.run(fs._info("bucket/missing"))
    assert exc.value.__cause__ is head_err
    assert asyncio.run(fs._exists("bucket/missing")) is False


def test_info_missing_key_preserves_plain_file_not_found_cause(monkeypatch):
    fs = S3FileSystem(asynchronous=True, skip_instance_cache=True)
    head_err = FileNotFoundError("Not Found")

    async def call_s3(method, *args, **kwargs):
        if method == "head_object":
            raise head_err
        if method == "list_objects_v2":
            return {"KeyCount": 0}
        raise AssertionError(f"Unexpected S3 call: {method}")

    monkeypatch.setattr(fs, "_call_s3", call_s3)

    with pytest.raises(FileNotFoundError, match=r"^bucket/missing$") as exc:
        asyncio.run(fs._info("bucket/missing"))
    assert exc.value.__cause__ is head_err


def test_open_missing_key_preserves_client_error_cause(monkeypatch):
    fs = S3FileSystem(anon=True, skip_instance_cache=True)
    head_err = _client_error("404", "Not Found", "HeadObject")

    async def call_s3(method, *args, **kwargs):
        if method == "head_object":
            raise translate_boto_error(head_err)
        if method == "list_objects_v2":
            return {"KeyCount": 0}
        raise AssertionError(f"Unexpected S3 call: {method}")

    monkeypatch.setattr(fs, "_call_s3", call_s3)

    with pytest.raises(FileNotFoundError, match=r"^bucket/missing$") as exc:
        fs.open("s3://bucket/missing", "rb")
    assert exc.value.__cause__ is head_err


def test_info_missing_bucket_keeps_listing_cause(monkeypatch):
    fs = S3FileSystem(asynchronous=True, skip_instance_cache=True)
    head_err = _client_error("404", "Not Found", "HeadObject")
    list_err = _client_error(
        "NoSuchBucket", "The specified bucket does not exist", "ListObjectsV2"
    )

    async def call_s3(method, *args, **kwargs):
        if method == "head_object":
            raise translate_boto_error(head_err)
        if method == "list_objects_v2":
            raise translate_boto_error(list_err)
        raise AssertionError(f"Unexpected S3 call: {method}")

    monkeypatch.setattr(fs, "_call_s3", call_s3)

    with pytest.raises(FileNotFoundError) as exc:
        asyncio.run(fs._info("missing-bucket/key"))
    assert exc.value.__cause__ is list_err


@pytest.mark.parametrize(
    "path,failing_method,operation",
    [
        ("bucket/key", "head_object", "HeadObject"),
        ("bucket", "head_bucket", "HeadBucket"),
        ("bucket/key", "list_objects_v2", "ListObjectsV2"),
    ],
)
def test_info_direct_client_error_preserves_cause(
    monkeypatch, path, failing_method, operation
):
    fs = S3FileSystem(asynchronous=True, skip_instance_cache=True)
    client_err = _client_error("500", "Internal Error", operation)

    async def call_s3(method, *args, **kwargs):
        if method == failing_method:
            raise client_err
        if method == "head_object":
            raise translate_boto_error(_client_error("404", "Not Found", "HeadObject"))
        raise AssertionError(f"Unexpected S3 call: {method}")

    monkeypatch.setattr(fs, "_call_s3", call_s3)

    with pytest.raises(OSError) as exc:
        asyncio.run(fs._info(path))
    assert exc.value.__cause__ is client_err


def test_info_existing_directory_succeeds_after_head_404(monkeypatch):
    fs = S3FileSystem(asynchronous=True, skip_instance_cache=True)
    head_err = _client_error("404", "Not Found", "HeadObject")

    async def call_s3(method, *args, **kwargs):
        if method == "head_object":
            raise translate_boto_error(head_err)
        if method == "list_objects_v2":
            return {"KeyCount": 1, "Contents": [{"Key": "dir/file.txt"}]}
        raise AssertionError(f"Unexpected S3 call: {method}")

    monkeypatch.setattr(fs, "_call_s3", call_s3)

    info = asyncio.run(fs._info("bucket/dir"))
    assert info == {
        "name": "bucket/dir",
        "type": "directory",
        "size": 0,
        "StorageClass": "DIRECTORY",
    }


def test_info_missing_version_preserves_version_error_chain(monkeypatch):
    fs = S3FileSystem(asynchronous=True, version_aware=True, skip_instance_cache=True)
    head_err = _client_error("NoSuchVersion", "Version does not exist", "HeadObject")

    async def call_s3(method, *args, **kwargs):
        if method == "head_object":
            raise translate_boto_error(head_err)
        raise AssertionError(f"Unexpected S3 call: {method}")

    monkeypatch.setattr(fs, "_call_s3", call_s3)

    with pytest.raises(FileNotFoundError, match=r"bucket/key \(version_id=v1\)") as exc:
        asyncio.run(fs._info("bucket/key", version_id="v1"))
    assert isinstance(exc.value.__cause__, FileNotFoundError)
    assert exc.value.__cause__.__cause__ is head_err
