import pytest
from botocore.exceptions import ClientError

from s3fs.errors import translate_boto_error


@pytest.mark.parametrize("storage_class_in_error", [True, False])
def test_invalid_object_state_reports_storage_class(storage_class_in_error):
    response = {"Error": {"Code": "InvalidObjectState", "Message": "Archived object"}}
    target = response["Error"] if storage_class_in_error else response
    target["StorageClass"] = "DEEP_ARCHIVE"
    error = ClientError(response, "GetObject")

    translated = translate_boto_error(error)

    assert isinstance(translated, PermissionError)
    assert str(translated) == "Archived object (storage class: DEEP_ARCHIVE)"
    assert translated.__cause__ is error
    assert str(translate_boto_error(error, message="Custom message")) == "Custom message"


def test_invalid_object_state_without_storage_class():
    error = ClientError(
        {"Error": {"Code": "InvalidObjectState", "Message": "Archived object"}},
        "GetObject",
    )
    assert str(translate_boto_error(error)) == "Archived object"
