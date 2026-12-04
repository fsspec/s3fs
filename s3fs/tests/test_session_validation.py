import aiobotocore.session
import botocore.session
import pytest

from s3fs import S3FileSystem


def test_botocore_session_rejected():
    session = botocore.session.Session()
    with pytest.raises(TypeError, match="aiobotocore.session.AioSession"):
        S3FileSystem(session=session, skip_instance_cache=True)


def test_aiobotocore_session_accepted():
    session = aiobotocore.session.AioSession()
    fs = S3FileSystem(session=session, skip_instance_cache=True)
    assert fs.session is session
