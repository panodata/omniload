# Copyright 2022-2025 ScaleVector
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""This is a helper module that contains function which validate and process data"""

import re
from collections import Counter
from typing import Any, Iterator, List, NamedTuple, Optional, Tuple, Union

import dlt
from dlt.common import logger, pendulum
from dlt.common.data_types import TDataType
from dlt.common.typing import DictStrAny

# this string comes before the id
URL_ID_IDENTIFIER = "d"
# time info
SECONDS_PER_DAY = 86400
# TIMEZONE info
DLT_TIMEZONE = "UTC"
# number of seconds from UNIX timestamp origin (1st Jan 1970) to serial number origin (30th Dec 1899)
TIMESTAMP_CONST = -2209161600.0
# compiled regex to extract ranges
RE_PARSE_RANGE = re.compile(
    r"^(?:(?P<sheet>[\'\w\s]+)!)?(?P<start_col>[A-Z]+)(?P<start_row>\d+):(?P<end_col>[A-Z]+)(?P<end_row>\d+)$"
)


class ParsedRange(NamedTuple):
    sheet_name: str
    start_col: str
    start_row: int
    end_col: str
    end_row: int

    @classmethod
    def parse_range(cls, s: str) -> "ParsedRange":
        match = RE_PARSE_RANGE.match(s)
        if match:
            parsed_dict = match.groupdict()
            return ParsedRange(
                parsed_dict["sheet"].strip("'"),
                parsed_dict["start_col"],
                int(parsed_dict["start_row"]),
                parsed_dict["end_col"],
                int(parsed_dict["end_row"]),
            )
        else:
            raise ValueError(s)

    def __str__(self) -> str:
        return f"{self.sheet_name}!{self.start_col}{self.start_row}:{self.end_col}{self.end_row}"

    @staticmethod
    def shift_column(col: str, shift: int) -> str:
        """
        Shift a Google Sheets column string by a given number of positions.

        Parameters:
        col (str): The original column string.
        shift (int): The number of positions to shift the column.

        Returns:
        str: The new column string after shifting.
        """
        # Convert column string to column index (1-indexed)
        col_num = 0
        for i, char in enumerate(reversed(col)):
            col_num += (ord(char.upper()) - 65 + 1) * (26**i)

        # Shift the column index
        col_num += shift

        # Convert back to column string
        col_str = ""
        while col_num > 0:
            col_num, remainder = divmod(col_num - 1, 26)
            col_str = chr(65 + remainder) + col_str

        return col_str


def get_spreadsheet_id(url_or_id: str) -> str:
    """
    Receives an ID or URL to a Google Spreadsheet and returns the spreadsheet ID as a string.

    Args:
        url_or_id (str): The ID or URL of the spreadsheet.

    Returns:
        str: The spreadsheet ID as a string.
    """

    # check if this is an url: http or https in it
    if re.match(r"http://|https://", url_or_id):
        # process url
        spreadsheet_id = extract_spreadsheet_id_from_url(url_or_id)
        return spreadsheet_id
    else:
        # just return id
        return url_or_id


def extract_spreadsheet_id_from_url(url: str) -> str:
    """
    Takes a URL to a Google spreadsheet and computes the spreadsheet ID from it according to the spreadsheet URL formula: https://docs.google.com/spreadsheets/d/<spreadsheet_id>/edit.
    If the URL is not formatted correctly, a ValueError will be raised.

    Args:
        url (str): The URL to the spreadsheet.

    Returns:
        str: The spreadsheet ID as a string.

    Raises:
        ValueError: If the URL is not properly formatted.
    """

    # split on the '/'
    parts = url.split("/")
    # loop through parts
    for i in range(len(parts)):
        if parts[i] == URL_ID_IDENTIFIER and i + 1 < len(parts):
            # if the id part is left empty then the url is not formatted correctly
            if parts[i + 1] == "":
                raise ValueError(f"Spreadsheet ID is an empty string in url: {url}")
            else:
                return parts[i + 1]
    raise ValueError(f"Invalid URL. Cannot find spreadsheet ID in url: {url}")


def get_range_headers(headers_metadata: List[DictStrAny], range_name: str) -> List[str]:
    """
    Retrieves the headers for columns from the metadata of a range.

    Blank or missing header cells are auto-named ``col_N``. Non-string header
    values and duplicate header names (after normalization) are rejected so
    that data is never silently lost.

    Args:
        headers_metadata (List[DictStrAny]): Metadata for the first 2 rows of a range.
        range_name (str): The name of the range as appears in the metadata.

    Returns:
        List[str]: A list of headers, one per column.

    Raises:
        ValueError: If a header cell contains a non-string value, or if the
            header names are not unique after normalization.
    """
    headers = []
    for idx, header in enumerate(headers_metadata):
        header_val: Optional[str] = None
        effective_value = header.get("effectiveValue", {}) if header else {}
        if "stringValue" in effective_value:
            header_val = header["formattedValue"]
        elif effective_value or (header and "formattedValue" in header):
            # a cell with a number, boolean, error, ... is not a usable header
            value = header.get("formattedValue", effective_value)
            raise ValueError(
                f"In range {range_name}, header value {value!r} at position "
                f"{idx + 1} is not a string! Header cells must contain text."
            )
        # if there's no formatted value then the cell is empty (no empty string
        # as well!) in that case add an auto name and move on
        if not header_val:
            header_val = f"col_{idx + 1}"
            logger.warning(
                f"In range {range_name}, header at position {idx + 1} is empty. "
                f"Using auto-generated header {header_val!r}."
            )
        headers.append(header_val)

    # make sure that headers are unique, first normalize the headers
    normalize_identifier = dlt.current.source_schema().naming.normalize_identifier
    normalized_headers = [normalize_identifier(header) for header in headers]
    header_mappings = dict(zip(headers, normalized_headers))
    normalized_counts = Counter(normalized_headers)
    duplicates = sorted(
        normalized for normalized, count in normalized_counts.items() if count > 1
    )
    if duplicates:
        mappings = ", ".join(
            f"{header}->{normalized}" for header, normalized in header_mappings.items()
        )
        raise ValueError(
            f"Header names in range {range_name} must be unique after "
            "normalization, otherwise data in columns with duplicate header "
            f"names can be lost. Duplicate normalized headers: {duplicates}. "
            f"Header mappings: {mappings}. Please make your header names unique."
        )

    return headers


def get_data_types(
    data_row_metadata: List[DictStrAny],
) -> List[Optional[TDataType]]:
    """
    Determines if each column in the first line of a range contains datetime objects.

    Args:
        data_row_metadata (List[DictStrAny]): Metadata of the first row of data

    Returns:
        List[TDataType]: "timestamp" or "data" indicating the date/time type for a column, otherwise None
    """

    # get data for 1st column and process them, if empty just return an empty list
    try:
        data_types: List[Optional[TDataType]] = []
        for _idx, val_dict in enumerate(data_row_metadata):
            try:
                data_type = val_dict["effectiveFormat"]["numberFormat"]["type"]
                if data_type in ["DATE_TIME", "TIME"]:
                    data_types.append("timestamp")
                elif data_type == "DATE":
                    data_types.append("date")
                else:
                    # Non-date formats still need an entry, otherwise every
                    # following column reads the previous column's type.
                    data_types.append(None)
            except KeyError:
                data_types.append(None)
        return data_types
    except IndexError:
        return []


def serial_date_to_datetime(
    serial_number: Union[int, float], data_type: TDataType
) -> Union[pendulum.DateTime, pendulum.Date]:
    """
    Converts a serial number to a datetime (if input is float) or date (if input is int).

    Args:
        serial_number (Union[int, float, str, bool]): The Lotus Notes serial number

    Returns:
        Union[pendulum.DateTime, str, bool]: The converted datetime object, or the original value if conversion fails.
    """
    # To get the seconds passed since the start date of serial numbers we round the product of the number of seconds in a day and the serial number
    conv_datetime: pendulum.DateTime = pendulum.from_timestamp(
        0, DLT_TIMEZONE
    ) + pendulum.duration(
        seconds=TIMESTAMP_CONST + round(SECONDS_PER_DAY * serial_number)
    )
    # int values are dates, float values are datetimes
    if data_type == "date":
        return conv_datetime.date()  # type: ignore[no-any-return]

    return conv_datetime


def process_range(
    sheet_values: List[List[Any]],
    headers: List[str],
    data_types: List[Optional[TDataType]],
) -> Iterator[DictStrAny]:
    """
    Yields lists of values as dictionaries, converts data times and handles empty rows and cells. Please note:
    1. empty rows get ignored
    2. empty cells are converted to None (and then to NULL by dlt)
    3. rows shorter than the headers are padded with None
    4. data in columns without headers will be dropped

    Args:
        sheet_val (List[List[Any]]): range values without the header row
        headers (List[str]): names of the headers
        data_types: List[TDataType]: "timestamp" and "date" or None for each column

    Yields:
        DictStrAny: A dictionary version of the table. It generates a dictionary of the type {header: value} for every row.
    """

    for row in sheet_values:
        # empty row; skip
        if not row:
            continue
        table_dict = {}
        # process both rows and check for differences to spot dates
        for idx, header in enumerate(headers):
            # rows can be shorter than the header row; pad missing trailing
            # cells with None instead of truncating the row
            val = row[idx] if idx < len(row) else None
            data_type = data_types[idx] if idx < len(data_types) else None
            # 3 main cases: null cell value, datetime value, every other value
            # handle null values properly. Null cell values are returned as empty strings, this will cause dlt to create new columns and fill them with empty strings
            if val == "":
                fill_val = None
            elif data_type in ["timestamp", "date"]:
                # the datetimes are inferred from first row of data. if next rows have inconsistent data types - pass the values to dlt to deal with them
                if not isinstance(val, (int, float)) or isinstance(val, bool):
                    fill_val = val
                else:
                    fill_val = serial_date_to_datetime(val, data_type)
            else:
                fill_val = val
            table_dict[header] = fill_val
        yield table_dict


def trim_range_top_left(
    parsed_range: ParsedRange, range_values: List[List[Any]]
) -> Tuple[ParsedRange, List[List[Any]]]:
    # skip empty rows and then empty columns
    # skip empty rows
    shift_x = 0
    for row in range_values:
        if row:
            break
        else:
            shift_x += 1
    if shift_x > 0:
        range_values = range_values[shift_x:]
    # skip empty columns
    shift_y = 0
    if len(range_values) > 0:
        for col in range_values[0]:
            if col == "":
                shift_y += 1
            else:
                break
        if shift_y > 0:
            # skip all columns
            for idx, row in enumerate(range_values):
                range_values[idx] = row[shift_y:]
    parsed_range = parsed_range._replace(
        start_row=parsed_range.start_row + shift_x,
        start_col=ParsedRange.shift_column(parsed_range.start_col, shift_y),
    )
    return parsed_range, range_values
