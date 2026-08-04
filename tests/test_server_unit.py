import ast
import os
import stat
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

from mcp import Client

from mcp_google_sheets import server


class FakeRequest:
    def __init__(self, result):
        self.result = result

    def execute(self):
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


class RecordingValuesResource:
    def __init__(self):
        self.calls = []
        self.get_results = {}
        self.update_result = {"updatedCells": 4}
        self.append_result = {"updates": {"updatedRows": 1}}
        self.batch_update_result = {"totalUpdatedCells": 4}

    def get(self, **kwargs):
        self.calls.append(("values.get", kwargs))
        result = self.get_results.get(kwargs.get("range"), {"values": []})
        return FakeRequest(result)

    def update(self, **kwargs):
        self.calls.append(("values.update", kwargs))
        return FakeRequest(self.update_result)

    def append(self, **kwargs):
        self.calls.append(("values.append", kwargs))
        return FakeRequest(self.append_result)

    def batchUpdate(self, **kwargs):
        self.calls.append(("values.batchUpdate", kwargs))
        return FakeRequest(self.batch_update_result)


class RecordingSheetsSubresource:
    def __init__(self):
        self.calls = []
        self.copy_result = {"sheetId": 99, "title": "Copy of Sheet1"}

    def copyTo(self, **kwargs):
        self.calls.append(("sheets.copyTo", kwargs))
        return FakeRequest(self.copy_result)


class RecordingSpreadsheetsResource:
    def __init__(self):
        self.calls = []
        self.values_resource = RecordingValuesResource()
        self.sheets_resource = RecordingSheetsSubresource()
        self.metadata = {
            "properties": {"title": "Book"},
            "namedRanges": [
                {
                    "namedRangeId": "named-range-1",
                    "name": "NamedScores",
                    "range": {
                        "sheetId": 123,
                        "startRowIndex": 0,
                        "endRowIndex": 3,
                        "startColumnIndex": 0,
                        "endColumnIndex": 2,
                    },
                }
            ],
            "sheets": [
                {
                    "properties": {"title": "Sheet1", "sheetId": 123},
                    "tables": [
                        {
                            "tableId": "table-1",
                            "name": "ScoresTable",
                            "range": {
                                "sheetId": 123,
                                "startRowIndex": 0,
                                "endRowIndex": 3,
                                "startColumnIndex": 0,
                                "endColumnIndex": 2,
                            },
                            "columnProperties": [
                                {
                                    "columnIndex": 0,
                                    "columnName": "Name",
                                    "columnType": "TEXT",
                                },
                                {
                                    "columnIndex": 1,
                                    "columnName": "Score",
                                    "columnType": "NUMBER",
                                },
                            ],
                        }
                    ],
                },
                {"properties": {"title": "Data", "sheetId": 456}},
            ],
        }
        self.batch_update_result = {"replies": [{"addChart": {"chart": {"chartId": 7}}}]}

    def get(self, **kwargs):
        self.calls.append(("spreadsheets.get", kwargs))
        return FakeRequest(self.metadata)

    def values(self):
        return self.values_resource

    def sheets(self):
        return self.sheets_resource

    def batchUpdate(self, **kwargs):
        self.calls.append(("spreadsheets.batchUpdate", kwargs))
        return FakeRequest(self.batch_update_result)


class RecordingSheetsService:
    def __init__(self):
        self.spreadsheets_resource = RecordingSpreadsheetsResource()

    def spreadsheets(self):
        return self.spreadsheets_resource


class RecordingFilesResource:
    def __init__(self):
        self.calls = []
        self.create_result = {
            "id": "spreadsheet-id",
            "name": "Created Sheet",
            "parents": ["folder-id"],
        }
        self.list_result = {
            "files": [
                {
                    "id": "one",
                    "name": "Budget 2026",
                    "createdTime": "2026-01-01T00:00:00Z",
                    "modifiedTime": "2026-01-02T00:00:00Z",
                    "owners": [{"emailAddress": "owner@example.com"}],
                    "webViewLink": "https://example.test/sheet",
                    "parents": ["folder-id"],
                }
            ]
        }

    def create(self, **kwargs):
        self.calls.append(("files.create", kwargs))
        return FakeRequest(self.create_result)

    def list(self, **kwargs):
        self.calls.append(("files.list", kwargs))
        return FakeRequest(self.list_result)


class RecordingDriveService:
    def __init__(self):
        self.files_resource = RecordingFilesResource()

    def files(self):
        return self.files_resource


def fake_ctx(sheets_service=None, drive_service=None, folder_id=None):
    lifespan_context = SimpleNamespace(
        sheets_service=sheets_service,
        drive_service=drive_service,
        folder_id=folder_id,
    )
    request_context = SimpleNamespace(lifespan_context=lifespan_context)
    return SimpleNamespace(request_context=request_context)


class ParseEnabledToolsTests(unittest.TestCase):
    def test_cli_include_tools_takes_precedence_over_environment(self):
        with patch.object(sys, "argv", ["mcp-google-sheets", "--include-tools", "a, b"]):
            with patch.dict(os.environ, {"ENABLED_TOOLS": "c"}, clear=False):
                self.assertEqual(server._parse_enabled_tools(), {"a", "b"})

    def test_empty_configuration_enables_all_tools(self):
        with patch.object(sys, "argv", ["mcp-google-sheets"]):
            with patch.dict(os.environ, {}, clear=True):
                self.assertIsNone(server._parse_enabled_tools())


class StdioSafetyTests(unittest.TestCase):
    def test_server_module_does_not_call_print(self):
        source_path = os.path.abspath(server.__file__)
        with open(source_path, "r", encoding="utf-8") as source_file:
            tree = ast.parse(source_file.read(), filename=source_path)

        print_calls = [
            node.lineno
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "print"
        ]

        self.assertEqual(print_calls, [])

    def test_main_writes_no_diagnostics_to_stdout(self):
        with patch.object(server.mcp, "run") as run:
            with patch.object(server, "_configure_logging"):
                with patch.object(server.logger, "info"):
                    with patch.object(sys, "argv", ["mcp-google-sheets"]):
                        with redirect_stdout(StringIO()) as stdout:
                            server.main()

        self.assertEqual(stdout.getvalue(), "")
        run.assert_called_once_with(transport="stdio")

    def test_main_configures_logging(self):
        with patch.object(server.mcp, "run") as run:
            with patch.object(server, "_configure_logging") as configure_logging:
                with patch.object(server.logger, "info"):
                    with patch.object(sys, "argv", ["mcp-google-sheets"]):
                        server.main()

        configure_logging.assert_called_once_with()
        run.assert_called_once_with(transport="stdio")

    def test_main_passes_network_binding_to_http_transports(self):
        for transport in ("sse", "streamable-http"):
            with self.subTest(transport=transport):
                with patch.object(server.mcp, "run") as run:
                    with patch.object(server, "_configure_logging"):
                        with patch.object(server.logger, "info"):
                            with patch.object(server, "_resolved_host", "127.0.0.1"):
                                with patch.object(server, "_resolved_port", 9000):
                                    with patch.object(
                                        sys,
                                        "argv",
                                        ["mcp-google-sheets", "--transport", transport],
                                    ):
                                        server.main()

                run.assert_called_once_with(
                    transport=transport,
                    host="127.0.0.1",
                    port=9000,
                )

    def test_main_rejects_unknown_transport(self):
        with patch.object(server.mcp, "run") as run:
            with patch.object(server, "_configure_logging"):
                with patch.object(server.logger, "info"):
                    with patch.object(
                        sys,
                        "argv",
                        ["mcp-google-sheets", "--transport", "websocket"],
                    ):
                        with self.assertRaisesRegex(ValueError, "Unsupported transport"):
                            server.main()

        run.assert_not_called()


class OAuthCredentialSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_reauthentication_prompt_does_not_write_to_stdout(self):
        credentials = SimpleNamespace(to_json=lambda: '{"refresh_token": "secret"}')
        flow = SimpleNamespace()

        def run_local_server(
            *,
            port=0,
            authorization_prompt_message="Please visit this URL: {url}",
        ):
            if authorization_prompt_message:
                print(authorization_prompt_message.format(url="https://example.test/auth"))
            return credentials

        flow.run_local_server = Mock(side_effect=run_local_server)

        with tempfile.TemporaryDirectory() as temporary_directory:
            token_path = os.path.join(temporary_directory, "token.json")
            with (
                patch.object(server, "CREDENTIALS_CONFIG", None),
                patch.object(server, "SERVICE_ACCOUNT_PATH", ""),
                patch.object(server, "TOKEN_PATH", token_path),
                patch.object(server, "CREDENTIALS_PATH", "client-secret.json"),
                patch.object(
                    server.InstalledAppFlow,
                    "from_client_secrets_file",
                    return_value=flow,
                ),
                patch.object(server, "_build_google_service", side_effect=[object(), object()]),
                redirect_stdout(StringIO()) as stdout,
            ):
                async with server.spreadsheet_lifespan(server.mcp):
                    pass

        self.assertEqual(stdout.getvalue(), "")
        flow.run_local_server.assert_called_once_with(
            port=0,
            authorization_prompt_message=None,
        )

    async def test_reauthentication_writes_private_token_file(self):
        credentials = SimpleNamespace(to_json=lambda: '{"refresh_token": "secret"}')
        flow = SimpleNamespace(run_local_server=Mock(return_value=credentials))

        with tempfile.TemporaryDirectory() as temporary_directory:
            token_path = os.path.join(temporary_directory, "token.json")
            previous_umask = os.umask(0o022)
            try:
                with (
                    patch.object(server, "CREDENTIALS_CONFIG", None),
                    patch.object(server, "SERVICE_ACCOUNT_PATH", ""),
                    patch.object(server, "TOKEN_PATH", token_path),
                    patch.object(server, "CREDENTIALS_PATH", "client-secret.json"),
                    patch.object(
                        server.InstalledAppFlow,
                        "from_client_secrets_file",
                        return_value=flow,
                    ),
                    patch.object(
                        server,
                        "_build_google_service",
                        side_effect=[object(), object()],
                    ),
                ):
                    async with server.spreadsheet_lifespan(server.mcp):
                        pass
            finally:
                os.umask(previous_umask)

            token_mode = stat.S_IMODE(os.stat(token_path).st_mode)
            with open(token_path, "r", encoding="utf-8") as token_file:
                token_contents = token_file.read()

        self.assertEqual(token_mode, 0o600)
        self.assertEqual(token_contents, credentials.to_json())

    async def test_refresh_tightens_existing_token_file_permissions(self):
        credentials = SimpleNamespace(
            valid=False,
            expired=True,
            refresh_token="refresh-token",
            refresh=Mock(),
            to_json=lambda: '{"refresh_token": "refreshed-secret"}',
        )

        with tempfile.TemporaryDirectory() as temporary_directory:
            token_path = os.path.join(temporary_directory, "token.json")
            with open(token_path, "w", encoding="utf-8") as token_file:
                token_file.write("{}")
            os.chmod(token_path, 0o644)

            with (
                patch.object(server, "CREDENTIALS_CONFIG", None),
                patch.object(server, "SERVICE_ACCOUNT_PATH", ""),
                patch.object(server, "TOKEN_PATH", token_path),
                patch.object(
                    server.Credentials,
                    "from_authorized_user_info",
                    return_value=credentials,
                ),
                patch.object(server, "_build_google_service", side_effect=[object(), object()]),
                patch.object(server.InstalledAppFlow, "from_client_secrets_file") as oauth_flow,
            ):
                async with server.spreadsheet_lifespan(server.mcp):
                    pass

            token_mode = stat.S_IMODE(os.stat(token_path).st_mode)
            with open(token_path, "r", encoding="utf-8") as token_file:
                token_contents = token_file.read()

        credentials.refresh.assert_called_once()
        oauth_flow.assert_not_called()
        self.assertEqual(token_mode, 0o600)
        self.assertEqual(token_contents, credentials.to_json())


class MCPRegistrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_in_memory_client_can_initialize_and_list_tools(self):
        sheets_service = RecordingSheetsService()
        drive_service = RecordingDriveService()

        with patch.object(server, "CREDENTIALS_CONFIG", "e30="):
            with patch.object(
                server.service_account.Credentials,
                "from_service_account_info",
                return_value=object(),
            ):
                with patch.object(
                    server,
                    "_build_google_service",
                    side_effect=[sheets_service, drive_service],
                ):
                    async with Client(server.mcp, mode="legacy") as client:
                        result = await client.list_tools(cache_mode="reload")

        tool_names = {registered_tool.name for registered_tool in result.tools}
        self.assertIn("list_named_ranges", tool_names)
        self.assertIn("list_tables", tool_names)

    def test_google_services_create_a_fresh_http_transport_per_request(self):
        credentials = object()
        discovery_http = object()
        request_http_one = object()
        request_http_two = object()
        authorized_discovery_http = object()
        authorized_request_http_one = object()
        authorized_request_http_two = object()
        service = object()

        with patch.object(
            server.httplib2,
            "Http",
            side_effect=[discovery_http, request_http_one, request_http_two],
        ) as http:
            with patch.object(
                server,
                "AuthorizedHttp",
                side_effect=[
                    authorized_discovery_http,
                    authorized_request_http_one,
                    authorized_request_http_two,
                ],
            ) as authorized_http:
                with patch.object(server, "HttpRequest") as http_request:
                    with patch.object(server, "build", return_value=service) as build:
                        result = server._build_google_service("sheets", "v4", credentials)
                        request_builder = build.call_args.kwargs["requestBuilder"]
                        request_builder(None, "first")
                        request_builder(None, "second", retries=2)

        self.assertIs(result, service)
        build.assert_called_once_with(
            "sheets",
            "v4",
            requestBuilder=request_builder,
            http=authorized_discovery_http,
            cache_discovery=False,
        )
        self.assertEqual(http.call_count, 3)
        self.assertEqual(
            authorized_http.call_args_list,
            [
                call(credentials, http=discovery_http),
                call(credentials, http=request_http_one),
                call(credentials, http=request_http_two),
            ],
        )
        self.assertEqual(
            http_request.call_args_list,
            [
                call(authorized_request_http_one, "first"),
                call(authorized_request_http_two, "second", retries=2),
            ],
        )

    async def test_mcp2_tool_catalog_contains_custom_tools(self):
        tools = await server.mcp.list_tools()
        tools_by_name = {registered_tool.name: registered_tool for registered_tool in tools}

        custom_tools = {
            "list_named_ranges",
            "get_named_range_data",
            "get_named_range_formulas",
            "update_named_range_data",
            "create_named_range",
            "delete_named_range",
            "list_tables",
            "get_table_data",
            "get_table_formulas",
            "update_table_data",
            "append_table_rows",
            "create_table",
            "delete_table",
        }

        self.assertTrue(custom_tools.issubset(tools_by_name))
        self.assertNotIn(
            "ctx",
            tools_by_name["get_named_range_data"].input_schema["properties"],
        )

    async def test_mcp2_resource_template_is_registered(self):
        templates = await server.mcp.list_resource_templates()

        self.assertTrue(
            any(
                template.uri_template == "spreadsheet://{spreadsheet_id}/info"
                for template in templates
            )
        )


class A1HelperTests(unittest.TestCase):
    def test_column_index_to_letter(self):
        self.assertEqual(server._column_index_to_letter(0), "A")
        self.assertEqual(server._column_index_to_letter(25), "Z")
        self.assertEqual(server._column_index_to_letter(26), "AA")
        self.assertEqual(server._column_index_to_letter(701), "ZZ")

    def test_parse_a1_range(self):
        self.assertEqual(
            server._parse_a1_notation("B2:D5"),
            {
                "startColumnIndex": 1,
                "startRowIndex": 1,
                "endColumnIndex": 4,
                "endRowIndex": 5,
            },
        )

    def test_parse_column_range(self):
        self.assertEqual(
            server._parse_a1_notation("A:C"),
            {"startColumnIndex": 0, "endColumnIndex": 3},
        )

    def test_parse_invalid_a1_range_raises(self):
        with self.assertRaises(ValueError):
            server._parse_a1_notation("not a range")

    def test_split_chart_source_ranges_splits_multi_column_table(self):
        source_range = {
            "sheetId": 123,
            "startRowIndex": 0,
            "endRowIndex": 3,
            "startColumnIndex": 0,
            "endColumnIndex": 3,
        }

        domain_range, series_ranges = server._split_chart_source_ranges(source_range)

        self.assertEqual(
            domain_range,
            {
                "sheetId": 123,
                "startRowIndex": 0,
                "endRowIndex": 3,
                "startColumnIndex": 0,
                "endColumnIndex": 1,
            },
        )
        self.assertEqual(
            series_ranges,
            [
                {
                    "sheetId": 123,
                    "startRowIndex": 0,
                    "endRowIndex": 3,
                    "startColumnIndex": 1,
                    "endColumnIndex": 2,
                },
                {
                    "sheetId": 123,
                    "startRowIndex": 0,
                    "endRowIndex": 3,
                    "startColumnIndex": 2,
                    "endColumnIndex": 3,
                },
            ],
        )


class ToolRequestConstructionTests(unittest.TestCase):
    def test_get_sheet_data_uses_values_api_by_default(self):
        sheets_service = RecordingSheetsService()
        values_resource = sheets_service.spreadsheets_resource.values_resource
        values_resource.get_results["Sheet1!A1:B2"] = {"values": [["a", "b"]]}

        result = server.get_sheet_data(
            "spreadsheet-id",
            "Sheet1",
            "A1:B2",
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertEqual(
            result,
            {
                "spreadsheetId": "spreadsheet-id",
                "valueRanges": [{"range": "Sheet1!A1:B2", "values": [["a", "b"]]}],
            },
        )
        self.assertEqual(
            values_resource.calls[-1],
            (
                "values.get",
                {"spreadsheetId": "spreadsheet-id", "range": "Sheet1!A1:B2"},
            ),
        )

    def test_update_cells_uses_user_entered_values(self):
        sheets_service = RecordingSheetsService()

        result = server.update_cells(
            "spreadsheet-id",
            "Sheet1",
            "A1:B2",
            [[1, 2], [3, 4]],
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertEqual(result, {"updatedCells": 4})
        self.assertEqual(
            sheets_service.spreadsheets_resource.values_resource.calls[-1],
            (
                "values.update",
                {
                    "spreadsheetId": "spreadsheet-id",
                    "range": "Sheet1!A1:B2",
                    "valueInputOption": "USER_ENTERED",
                    "body": {"values": [[1, 2], [3, 4]]},
                },
            ),
        )

    def test_batch_update_rejects_empty_requests_before_api_call(self):
        sheets_service = RecordingSheetsService()

        result = server.batch_update(
            "spreadsheet-id",
            [],
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertEqual(result, {"error": "requests list cannot be empty"})
        self.assertEqual(sheets_service.spreadsheets_resource.calls, [])

    def test_batch_update_sends_raw_requests(self):
        sheets_service = RecordingSheetsService()
        requests = [{"updateSheetProperties": {"fields": "title"}}]

        result = server.batch_update(
            "spreadsheet-id",
            requests,
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertEqual(result, {"replies": [{"addChart": {"chart": {"chartId": 7}}}]})
        self.assertEqual(
            sheets_service.spreadsheets_resource.calls[-1],
            (
                "spreadsheets.batchUpdate",
                {"spreadsheetId": "spreadsheet-id", "body": {"requests": requests}},
            ),
        )

    def test_add_rows_builds_insert_dimension_request(self):
        sheets_service = RecordingSheetsService()

        server.add_rows(
            "spreadsheet-id",
            "Sheet1",
            3,
            start_row=2,
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        _, call = sheets_service.spreadsheets_resource.calls[-1]
        self.assertEqual(call["spreadsheetId"], "spreadsheet-id")
        self.assertEqual(
            call["body"]["requests"][0]["insertDimension"],
            {
                "range": {
                    "sheetId": 123,
                    "dimension": "ROWS",
                    "startIndex": 2,
                    "endIndex": 5,
                },
                "inheritFromBefore": True,
            },
        )

    def test_add_rows_returns_error_for_missing_sheet(self):
        sheets_service = RecordingSheetsService()

        result = server.add_rows(
            "spreadsheet-id",
            "Missing",
            1,
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertEqual(result, {"error": "Sheet 'Missing' not found"})

    def test_create_spreadsheet_targets_requested_folder(self):
        drive_service = RecordingDriveService()

        with patch.object(server.logger, "info"):
            result = server.create_spreadsheet(
                "Created Sheet",
                folder_id="folder-id",
                ctx=fake_ctx(drive_service=drive_service),
            )

        self.assertEqual(
            result,
            {
                "spreadsheetId": "spreadsheet-id",
                "title": "Created Sheet",
                "folder": "folder-id",
            },
        )
        self.assertEqual(
            drive_service.files_resource.calls[-1],
            (
                "files.create",
                {
                    "supportsAllDrives": True,
                    "body": {
                        "name": "Created Sheet",
                        "mimeType": "application/vnd.google-apps.spreadsheet",
                        "parents": ["folder-id"],
                    },
                    "fields": "id, name, parents",
                },
            ),
        )

    def test_search_spreadsheets_clamps_page_size_and_returns_metadata(self):
        drive_service = RecordingDriveService()

        result = server.search_spreadsheets(
            "budget",
            max_results=500,
            ctx=fake_ctx(drive_service=drive_service),
        )

        self.assertEqual(result[0]["id"], "one")
        self.assertEqual(result[0]["owners"], ["owner@example.com"])
        _, call = drive_service.files_resource.calls[-1]
        self.assertEqual(call["pageSize"], 100)
        self.assertIn("name contains 'budget'", call["q"])
        self.assertIn("fullText contains 'budget'", call["q"])

    def test_find_in_spreadsheet_searches_cells_case_insensitively(self):
        sheets_service = RecordingSheetsService()
        values_resource = sheets_service.spreadsheets_resource.values_resource
        values_resource.get_results["Sheet1"] = {
            "values": [["Name", "Role"], ["Ada Lovelace", "Engineer"]]
        }
        values_resource.get_results["Data"] = {"values": [["Other"]]}

        result = server.find_in_spreadsheet(
            "spreadsheet-id",
            "ada",
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertEqual(result, [{"sheet": "Sheet1", "cell": "A2", "value": "Ada Lovelace"}])

    def test_add_chart_rejects_invalid_chart_type_before_api_call(self):
        sheets_service = RecordingSheetsService()

        result = server.add_chart(
            "spreadsheet-id",
            "Sheet1",
            "BAD",
            "A1:B2",
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertIn("Invalid chart type", result["error"])
        self.assertEqual(sheets_service.spreadsheets_resource.calls, [])

    def test_add_chart_builds_batch_update_request(self):
        sheets_service = RecordingSheetsService()

        result = server.add_chart(
            "spreadsheet-id",
            "Sheet1",
            "line",
            "A1:B5",
            title="Trend",
            x_axis_label="Month",
            y_axis_label="Value",
            position_x=10,
            position_y=20,
            width=300,
            height=200,
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertTrue(result["success"])
        _, call = sheets_service.spreadsheets_resource.calls[-1]
        add_chart = call["body"]["requests"][0]["addChart"]["chart"]
        self.assertEqual(call["spreadsheetId"], "spreadsheet-id")
        self.assertEqual(add_chart["spec"]["title"], "Trend")
        self.assertEqual(add_chart["spec"]["basicChart"]["chartType"], "LINE")
        self.assertEqual(
            add_chart["spec"]["basicChart"]["domains"][0]["domain"]["sourceRange"]["sources"],
            [
                {
                    "sheetId": 123,
                    "startColumnIndex": 0,
                    "startRowIndex": 0,
                    "endColumnIndex": 1,
                    "endRowIndex": 5,
                }
            ],
        )
        self.assertEqual(
            add_chart["spec"]["basicChart"]["series"][0]["series"]["sourceRange"]["sources"],
            [
                {
                    "sheetId": 123,
                    "startColumnIndex": 1,
                    "startRowIndex": 0,
                    "endColumnIndex": 2,
                    "endRowIndex": 5,
                }
            ],
        )
        self.assertEqual(
            add_chart["position"]["overlayPosition"],
            {
                "anchorCell": {"sheetId": 123, "rowIndex": 0, "columnIndex": 0},
                "offsetXPixels": 10,
                "offsetYPixels": 20,
                "widthPixels": 300,
                "heightPixels": 200,
            },
        )


class CustomRangeAndTableToolTests(unittest.TestCase):
    def test_list_named_ranges_includes_sheet_and_a1_context(self):
        sheets_service = RecordingSheetsService()

        result = server.list_named_ranges(
            "spreadsheet-id",
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertEqual(
            result,
            [
                {
                    "namedRangeId": "named-range-1",
                    "name": "NamedScores",
                    "sheetId": 123,
                    "sheetTitle": "Sheet1",
                    "a1Range": "Sheet1!A1:B3",
                    "startRowIndex": 0,
                    "endRowIndex": 3,
                    "startColumnIndex": 0,
                    "endColumnIndex": 2,
                }
            ],
        )

    def test_named_range_read_formula_and_update_requests(self):
        sheets_service = RecordingSheetsService()
        values = sheets_service.spreadsheets_resource.values_resource
        values.get_results["NamedScores"] = {
            "range": "NamedScores",
            "values": [["Name", "Score"], ["Ada", 42]],
        }
        ctx = fake_ctx(sheets_service=sheets_service)

        data = server.get_named_range_data("spreadsheet-id", "NamedScores", ctx=ctx)
        formulas = server.get_named_range_formulas("spreadsheet-id", "NamedScores", ctx=ctx)
        updated = server.update_named_range_data(
            "spreadsheet-id",
            "NamedScores",
            [["Grace", 37]],
            ctx=ctx,
        )

        self.assertEqual(data["values"][1], ["Ada", 42])
        self.assertEqual(formulas["range"], "NamedScores")
        self.assertEqual(values.calls[0], (
            "values.get",
            {"spreadsheetId": "spreadsheet-id", "range": "NamedScores"},
        ))
        self.assertEqual(values.calls[1], (
            "values.get",
            {
                "spreadsheetId": "spreadsheet-id",
                "range": "NamedScores",
                "valueRenderOption": "FORMULA",
            },
        ))
        self.assertEqual(updated, {"updatedCells": 4})
        self.assertEqual(values.calls[2], (
            "values.update",
            {
                "spreadsheetId": "spreadsheet-id",
                "range": "NamedScores",
                "valueInputOption": "USER_ENTERED",
                "body": {"values": [["Grace", 37]]},
            },
        ))

    def test_create_and_delete_named_range_requests(self):
        sheets_service = RecordingSheetsService()
        ctx = fake_ctx(sheets_service=sheets_service)

        server.create_named_range(
            "spreadsheet-id",
            "NewRange",
            "Sheet1",
            1,
            4,
            2,
            5,
            ctx=ctx,
        )
        _, create_call = sheets_service.spreadsheets_resource.calls[-1]
        server.delete_named_range("spreadsheet-id", "named-range-1", ctx=ctx)
        _, delete_call = sheets_service.spreadsheets_resource.calls[-1]

        self.assertEqual(
            create_call["body"]["requests"][0]["addNamedRange"]["namedRange"],
            {
                "name": "NewRange",
                "range": {
                    "sheetId": 123,
                    "startRowIndex": 1,
                    "endRowIndex": 4,
                    "startColumnIndex": 2,
                    "endColumnIndex": 5,
                },
            },
        )
        self.assertEqual(
            delete_call["body"]["requests"][0],
            {"deleteNamedRange": {"namedRangeId": "named-range-1"}},
        )

    def test_list_and_read_table_data_and_formulas(self):
        sheets_service = RecordingSheetsService()
        values = sheets_service.spreadsheets_resource.values_resource
        values.get_results["Sheet1!A1:B3"] = {
            "values": [["Name", "Score"], ["Ada", 42]],
        }
        ctx = fake_ctx(sheets_service=sheets_service)

        tables = server.list_tables("spreadsheet-id", ctx=ctx)
        data = server.get_table_data("spreadsheet-id", table_name="ScoresTable", ctx=ctx)
        formulas = server.get_table_formulas("spreadsheet-id", table_id="table-1", ctx=ctx)

        self.assertEqual(tables[0]["a1Range"], "Sheet1!A1:B3")
        self.assertEqual(tables[0]["columns"][1], {"name": "Score", "type": "NUMBER"})
        self.assertEqual(data["values"][1], ["Ada", 42])
        self.assertEqual(formulas["tableId"], "table-1")
        self.assertEqual(values.calls[-1], (
            "values.get",
            {
                "spreadsheetId": "spreadsheet-id",
                "range": "Sheet1!A1:B3",
                "valueRenderOption": "FORMULA",
            },
        ))

    def test_update_and_append_table_requests(self):
        sheets_service = RecordingSheetsService()
        values = sheets_service.spreadsheets_resource.values_resource
        ctx = fake_ctx(sheets_service=sheets_service)

        updated = server.update_table_data(
            "spreadsheet-id",
            [["Name", "Score"], ["Grace", 37]],
            table_name="ScoresTable",
            ctx=ctx,
        )
        appended = server.append_table_rows(
            "spreadsheet-id",
            [["Katherine", 41]],
            table_id="table-1",
            ctx=ctx,
        )

        self.assertEqual(updated, {"updatedCells": 4})
        self.assertEqual(appended, {"updates": {"updatedRows": 1}})
        self.assertEqual(values.calls[-2], (
            "values.update",
            {
                "spreadsheetId": "spreadsheet-id",
                "range": "Sheet1!A1:B3",
                "valueInputOption": "USER_ENTERED",
                "body": {"values": [["Name", "Score"], ["Grace", 37]]},
            },
        ))
        self.assertEqual(values.calls[-1], (
            "values.append",
            {
                "spreadsheetId": "spreadsheet-id",
                "range": "Sheet1!A1:B3",
                "valueInputOption": "USER_ENTERED",
                "insertDataOption": "INSERT_ROWS",
                "body": {"values": [["Katherine", 41]]},
            },
        ))

    def test_create_and_delete_table_requests(self):
        sheets_service = RecordingSheetsService()
        ctx = fake_ctx(sheets_service=sheets_service)

        server.create_table(
            "spreadsheet-id",
            "Sheet1",
            0,
            3,
            0,
            2,
            name="NewTable",
            ctx=ctx,
        )
        _, create_call = sheets_service.spreadsheets_resource.calls[-1]
        server.delete_table("spreadsheet-id", "table-1", ctx=ctx)
        _, delete_call = sheets_service.spreadsheets_resource.calls[-1]

        self.assertEqual(
            create_call["body"]["requests"][0]["addTable"]["table"],
            {
                "range": {
                    "sheetId": 123,
                    "startRowIndex": 0,
                    "endRowIndex": 3,
                    "startColumnIndex": 0,
                    "endColumnIndex": 2,
                },
                "name": "NewTable",
            },
        )
        self.assertEqual(
            delete_call["body"]["requests"][0],
            {"deleteTable": {"tableId": "table-1"}},
        )

    def test_spreadsheet_resource_uses_injected_context(self):
        sheets_service = RecordingSheetsService()

        result = server.get_spreadsheet_info(
            "spreadsheet-id",
            ctx=fake_ctx(sheets_service=sheets_service),
        )

        self.assertIn('"title": "Book"', result)
        self.assertIn('"title": "Sheet1"', result)


if __name__ == "__main__":
    unittest.main()
