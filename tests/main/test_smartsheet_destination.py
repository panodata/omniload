import pytest

from omniload.core.registry import destinations
from omniload.error import ValidationError
from omniload.target.smartsheet.api import SmartsheetDestination

SMARTSHEET_URI = "smartsheet://?access_token=test-token"


def test_destination_is_registered():
    assert destinations["smartsheet"] is SmartsheetDestination


def test_dlt_run_params_returns_sheet_id():
    assert SmartsheetDestination().dlt_run_params(
        SMARTSHEET_URI, "1234567890123456"
    ) == {"table_name": "1234567890123456"}


def test_non_numeric_sheet_id_is_rejected():
    with pytest.raises(ValidationError, match="numeric sheet ID"):
        SmartsheetDestination().dlt_run_params(SMARTSHEET_URI, "abc")


def test_missing_access_token_is_rejected():
    with pytest.raises(ValueError, match="access_token"):
        SmartsheetDestination().dlt_dest("smartsheet://", dest_table="123")


def test_merge_is_not_supported():
    assert SmartsheetDestination().supports_merge() is False


def test_full_refresh_is_refused():
    refusal = SmartsheetDestination().full_refresh_refusal()
    assert "--full-refresh" in refusal
    assert "--incremental-strategy append" in refusal