"""Unit tests for process_manifest_metadata.py:
  * Transfer Family user lookup (is_close_line_for_path, transfer_user_from_text_line,
    transfer_user_from_stream, find_transfer_family_user), both log formats (JSON and text).
  * Transfer Family upload failures (parse_partial_close_line, handle_transfer_upload_failure,
    and PARTIAL_CLOSE lines through handle_transfer_login_failures), both log formats.
  * Batch type and direction: classify_batch_type (3 files x 2 batch types),
    batch_type_label, and the "direction" in the patient report SQS message.

No AWS access is needed: boto3, psycopg2 and retry_utils are replaced with fakes.
Run from the folder that contains process_manifest_metadata.py:
    python test_process_manifest_metadata.py -v
"""
import importlib.util
import json
import os
import sys
import types
import unittest
from unittest import mock

# ---- Fake modules and environment, so the Lambda file can be imported locally ----
fake_boto3 = types.ModuleType("boto3")
fake_boto3.client = lambda *args, **kwargs: mock.MagicMock()
sys.modules["boto3"] = fake_boto3

fake_psycopg2 = types.ModuleType("psycopg2")
fake_psycopg2.Error = type("Error", (Exception,), {})
fake_psycopg2.connect = mock.MagicMock()
sys.modules["psycopg2"] = fake_psycopg2

fake_retry_utils = types.ModuleType("retry_utils")
fake_retry_utils.handle_retry = lambda error, event: True
sys.modules["retry_utils"] = fake_retry_utils

os.environ.setdefault("METADATA_QUEUE_URL", "https://sqs.example/queue")
os.environ.setdefault("DB_SECRET_ARN", "arn:aws-us-gov:secretsmanager:us-gov-west-1:123:secret:test")
os.environ.setdefault("DB_HOST", "db.example")

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "process_manifest_metadata", os.path.join(HERE, "process_manifest_metadata.py")
)
pmm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pmm)

BUCKET = "partner-bucket"
KEY = "BATCH01_Received_Report.txt"
PATH = f"/{BUCKET}/{KEY}"
STREAM = "Oracle.a1b2c3d4e5f6a7b8"


def json_line(activity, path, user="Oracle"):
    return json.dumps({"activity-type": activity, "path": path, "user": user, "bytes-in": 100})


def text_line(activity, path, user="Oracle"):
    return f"{user}.a1b2c3d4e5f6a7b8 {activity} Path={path} BytesIn=100"


class IsCloseLineForPathTests(unittest.TestCase):
    # ---- JSON format ----
    def test_json_close_exact_path_matches(self):
        self.assertTrue(pmm.is_close_line_for_path(json_line("CLOSE", PATH), PATH))

    def test_json_close_other_path_does_not_match(self):
        self.assertFalse(pmm.is_close_line_for_path(json_line("CLOSE", PATH + ".bak"), PATH))

    def test_json_partial_close_does_not_match(self):
        self.assertFalse(pmm.is_close_line_for_path(json_line("PARTIAL_CLOSE", PATH), PATH))

    def test_json_open_does_not_match(self):
        self.assertFalse(pmm.is_close_line_for_path(json_line("OPEN", PATH), PATH))

    # ---- text format ----
    def test_text_close_exact_path_matches(self):
        self.assertTrue(pmm.is_close_line_for_path(text_line("CLOSE", PATH), PATH))

    def test_text_close_at_end_of_line_matches(self):
        line = f"Oracle.a1b2c3d4e5f6a7b8 CLOSE Path={PATH}"
        self.assertTrue(pmm.is_close_line_for_path(line, PATH))

    def test_text_close_path_with_space_matches(self):
        path = f"/{BUCKET}/my file.txt"
        self.assertTrue(pmm.is_close_line_for_path(text_line("CLOSE", path), path))

    def test_text_close_longer_path_does_not_match(self):
        # Same start, longer name: must not be treated as the same file
        self.assertFalse(pmm.is_close_line_for_path(text_line("CLOSE", PATH + ".bak"), PATH))

    def test_text_close_other_bucket_does_not_match(self):
        self.assertFalse(pmm.is_close_line_for_path(text_line("CLOSE", "/other-bucket/" + KEY), PATH))

    def test_text_partial_close_does_not_match(self):
        self.assertFalse(pmm.is_close_line_for_path(text_line("PARTIAL_CLOSE", PATH), PATH))

    def test_text_close_word_not_near_start_does_not_match(self):
        # "CLOSE" only inside the path, not as the activity
        line = f"Oracle.a1b2c3d4e5f6a7b8 OPEN Mode=READ Path=/{BUCKET}/CLOSE {PATH}"
        self.assertFalse(pmm.is_close_line_for_path(line, PATH))

    def test_empty_or_none_message(self):
        self.assertFalse(pmm.is_close_line_for_path("", PATH))
        self.assertFalse(pmm.is_close_line_for_path(None, PATH))


class TransferUserHelperTests(unittest.TestCase):
    def test_user_from_stream_name(self):
        self.assertEqual(pmm.transfer_user_from_stream(STREAM), "Oracle")

    def test_user_from_stream_name_with_prefix(self):
        self.assertEqual(pmm.transfer_user_from_stream("ERRORS/" + STREAM), "Oracle")

    def test_user_from_text_line(self):
        self.assertEqual(pmm.transfer_user_from_text_line(text_line("CLOSE", PATH)), "Oracle")

    def test_no_user_from_json_line(self):
        self.assertIsNone(pmm.transfer_user_from_text_line(json_line("CLOSE", PATH)))

    def test_no_user_from_empty_line(self):
        self.assertIsNone(pmm.transfer_user_from_text_line(""))


class FindTransferFamilyUserTests(unittest.TestCase):
    def setUp(self):
        self.logs = mock.MagicMock()
        self.patches = [
            mock.patch.object(pmm, "logs", self.logs),
            mock.patch.object(pmm, "_transfer_log_groups", ["/aws/transfer/s-123"]),
            mock.patch.object(pmm.time, "sleep"),
        ]
        for p in self.patches:
            p.start()
        self.sleep = pmm.time.sleep

    def tearDown(self):
        for p in reversed(self.patches):
            p.stop()

    def test_filter_pattern_is_plain_text_close_and_path(self):
        self.logs.filter_log_events.return_value = {"events": []}
        pmm.find_transfer_family_user(BUCKET, KEY)
        kwargs = self.logs.filter_log_events.call_args.kwargs
        self.assertEqual(kwargs["filterPattern"], f'"CLOSE" "{PATH}"')
        self.assertEqual(kwargs["logGroupName"], "/aws/transfer/s-123")

    def test_json_event_returns_user_from_stream(self):
        self.logs.filter_log_events.return_value = {
            "events": [{"logStreamName": STREAM, "message": json_line("CLOSE", PATH)}]
        }
        self.assertEqual(pmm.find_transfer_family_user(BUCKET, KEY), "Oracle")

    def test_text_event_returns_user(self):
        self.logs.filter_log_events.return_value = {
            "events": [{"logStreamName": STREAM, "message": text_line("CLOSE", PATH)}]
        }
        self.assertEqual(pmm.find_transfer_family_user(BUCKET, KEY), "Oracle")

    def test_text_event_without_stream_name_uses_line(self):
        self.logs.filter_log_events.return_value = {
            "events": [{"message": text_line("CLOSE", PATH, user="Cerner")}]
        }
        self.assertEqual(pmm.find_transfer_family_user(BUCKET, KEY), "Cerner")

    def test_wrong_events_are_skipped_and_right_one_is_used(self):
        self.logs.filter_log_events.return_value = {"events": [
            {"logStreamName": "Wrong1.a1b2c3d4e5f6a7b8", "message": text_line("PARTIAL_CLOSE", PATH, "Wrong1")},
            {"logStreamName": "Wrong2.a1b2c3d4e5f6a7b8", "message": text_line("CLOSE", PATH + ".bak", "Wrong2")},
            {"logStreamName": STREAM, "message": json_line("CLOSE", PATH)},
        ]}
        self.assertEqual(pmm.find_transfer_family_user(BUCKET, KEY), "Oracle")

    def test_match_on_second_page(self):
        self.logs.filter_log_events.side_effect = [
            {"events": [], "nextToken": "page2"},
            {"events": [{"logStreamName": STREAM, "message": text_line("CLOSE", PATH)}]},
        ]
        self.assertEqual(pmm.find_transfer_family_user(BUCKET, KEY), "Oracle")
        self.assertEqual(self.logs.filter_log_events.call_args.kwargs["nextToken"], "page2")

    def test_not_found_retries_then_returns_none(self):
        self.logs.filter_log_events.return_value = {"events": []}
        self.assertIsNone(pmm.find_transfer_family_user(BUCKET, KEY))
        self.assertEqual(self.logs.filter_log_events.call_count, pmm.TRANSFER_LOG_ATTEMPTS)
        self.assertEqual(self.sleep.call_count, pmm.TRANSFER_LOG_ATTEMPTS - 1)

    def test_log_line_arrives_on_second_attempt(self):
        self.logs.filter_log_events.side_effect = [
            {"events": []},
            {"events": [{"logStreamName": STREAM, "message": json_line("CLOSE", PATH)}]},
        ]
        self.assertEqual(pmm.find_transfer_family_user(BUCKET, KEY), "Oracle")
        self.assertEqual(self.sleep.call_count, 1)

    def test_only_wrong_events_returns_none(self):
        self.logs.filter_log_events.return_value = {"events": [
            {"logStreamName": STREAM, "message": json_line("CLOSE", "/other-bucket/" + KEY)},
        ]}
        self.assertIsNone(pmm.find_transfer_family_user(BUCKET, KEY))


class ClassifyBatchTypeTests(unittest.TestCase):
    """3 files (manifest, report, zip) x 2 batch types (Received, Disclosure)."""
    CASES = [
        # (file name,                         expected batch type)
        ("BATCH01_inbound_Manifest.txt",        "RECEIVED"),
        ("BATCH01_outbound_Manifest.txt",       "DISCLOSURE"),
        ("BATCH01_Received_Report.txt",         "RECEIVED"),
        ("BATCH01_Disclosure_Report.txt",       "DISCLOSURE"),
        ("BATCH01_Received_CCDA.zip",           "RECEIVED"),
        ("BATCH01_Disclosure_CCDA.zip",         "DISCLOSURE"),
    ]

    def test_file_and_batch_type_combinations(self):
        for filename, expected in self.CASES:
            with self.subTest(filename=filename):
                self.assertEqual(pmm.classify_batch_type(filename), expected)

    def test_file_without_type_marker_returns_none(self):
        for filename in ("BATCH01_Manifest.txt", "BATCH01_Report.txt", "BATCH01_CCDA.zip"):
            with self.subTest(filename=filename):
                self.assertIsNone(pmm.classify_batch_type(filename))

    def test_non_target_file_returns_none(self):
        self.assertIsNone(pmm.classify_batch_type("BATCH01_Received_notes.pdf"))


class BatchTypeLabelTests(unittest.TestCase):
    def test_labels(self):
        for batch_type, expected in (("RECEIVED", "INBOUND_RECEIVED"),
                                     ("DISCLOSURE", "OUTBOUND_DISCLOSURE")):
            with self.subTest(batch_type=batch_type):
                self.assertEqual(pmm.batch_type_label(batch_type), expected)


class ReportMessageDirectionTests(unittest.TestCase):
    """The patient report SQS message carries the direction the Database Processor saves
    into patient_details.direction."""
    CASES = [
        # (batch type,  report file,                       expected direction)
        ("RECEIVED",   "BATCH01_Received_Report.txt",      "inbound"),
        ("DISCLOSURE", "BATCH01_Disclosure_Report.txt",    "outbound"),
    ]

    def test_direction_and_report_type_per_batch_type(self):
        for batch_type, report_file, expected in self.CASES:
            with self.subTest(batch_type=batch_type), \
                    mock.patch.object(pmm, "count_report_rows", return_value=0), \
                    mock.patch.object(pmm, "extract_received_report_rows", return_value=[]), \
                    mock.patch.object(pmm, "extract_disclosure_report_rows", return_value=[]):
                message = pmm.build_patient_report_metadata_message(
                    BUCKET, report_file, "BATCH01", batch_type,
                    manifest_meta={"key": "BATCH01_Manifest.txt"},
                    report_meta={"key": report_file, "size_bytes": 10},
                    manifest_expected_counts={"REPORT": 0},
                    partner_context={"partner_id": "p1"},
                )
                self.assertEqual(message["direction"], expected)
                self.assertEqual(message["report_type"], batch_type)


class ParsePartialCloseLineTests(unittest.TestCase):
    """parse_partial_close_line returns (is_partial_close, user, path), JSON and text formats."""

    def test_json_partial_close(self):
        self.assertEqual(pmm.parse_partial_close_line(json_line("PARTIAL_CLOSE", PATH)),
                         (True, "Oracle", PATH))

    def test_json_close_is_not_partial_close(self):
        self.assertEqual(pmm.parse_partial_close_line(json_line("CLOSE", PATH)),
                         (False, None, None))

    def test_json_auth_failure_is_not_partial_close(self):
        line = json.dumps({"activity-type": "AUTH_FAILURE", "user": "Oracle"})
        self.assertEqual(pmm.parse_partial_close_line(line), (False, None, None))

    def test_text_partial_close(self):
        self.assertEqual(pmm.parse_partial_close_line(text_line("PARTIAL_CLOSE", PATH)),
                         (True, "Oracle", PATH))

    def test_text_partial_close_path_at_end_of_line(self):
        line = f"Oracle.a1b2c3d4e5f6a7b8 PARTIAL_CLOSE Path={PATH}"
        self.assertEqual(pmm.parse_partial_close_line(line), (True, "Oracle", PATH))

    def test_text_partial_close_path_with_space(self):
        path = f"/{BUCKET}/BATCH01 Received Report.txt"
        line = f"Oracle.a1b2c3d4e5f6a7b8 PARTIAL_CLOSE Path={path} Mode=CREATE BytesIn=100"
        self.assertEqual(pmm.parse_partial_close_line(line), (True, "Oracle", path))

    def test_text_close_is_not_partial_close(self):
        self.assertEqual(pmm.parse_partial_close_line(text_line("CLOSE", PATH)),
                         (False, None, None))

    def test_text_partial_close_without_path(self):
        line = "Oracle.a1b2c3d4e5f6a7b8 PARTIAL_CLOSE BytesIn=100"
        self.assertEqual(pmm.parse_partial_close_line(line), (True, "Oracle", None))

    def test_empty_or_none_message(self):
        for message in ("", None, "   "):
            with self.subTest(message=message):
                self.assertEqual(pmm.parse_partial_close_line(message), (False, None, None))


class HandleTransferUploadFailureTests(unittest.TestCase):
    """handle_transfer_upload_failure publishes PartnerUploadFailures for PARTIAL_CLOSE lines only."""

    def setUp(self):
        self.metric = mock.patch.object(pmm, "put_partner_metric").start()
        self.lookup = mock.patch.object(pmm, "get_partner_name_for_bucket").start()
        mock.patch.dict(pmm._bucket_partner_ids, {BUCKET: "p1"}, clear=True).start()
        self.addCleanup(mock.patch.stopall)

    def assert_upload_failure(self, partner_id, user):
        self.metric.assert_called_once_with(
            "HIE/OperationalMonitoring", "PartnerUploadFailures", partner_id, 1,
            extra_dimensions=[{"Name": "TransferUser", "Value": user}]
        )

    def test_json_partial_close_counted_for_partner(self):
        self.assertTrue(pmm.handle_transfer_upload_failure(json_line("PARTIAL_CLOSE", PATH), STREAM))
        self.lookup.assert_called_once_with(BUCKET)
        self.assert_upload_failure("p1", "Oracle")

    def test_text_partial_close_counted_for_partner(self):
        self.assertTrue(pmm.handle_transfer_upload_failure(text_line("PARTIAL_CLOSE", PATH), STREAM))
        self.assert_upload_failure("p1", "Oracle")

    def test_close_line_is_not_counted(self):
        for line in (json_line("CLOSE", PATH), text_line("CLOSE", PATH)):
            with self.subTest(line=line):
                self.assertFalse(pmm.handle_transfer_upload_failure(line, STREAM))
        self.metric.assert_not_called()

    def test_user_from_stream_when_json_line_has_no_user(self):
        line = json.dumps({"activity-type": "PARTIAL_CLOSE", "path": PATH})
        self.assertTrue(pmm.handle_transfer_upload_failure(line, STREAM))
        self.assert_upload_failure("p1", "Oracle")

    def test_unknown_user_when_no_user_anywhere(self):
        line = json.dumps({"activity-type": "PARTIAL_CLOSE", "path": PATH})
        self.assertTrue(pmm.handle_transfer_upload_failure(line, None))
        self.assert_upload_failure("p1", "Unknown")

    def test_unregistered_bucket_counted_under_all_only(self):
        line = json_line("PARTIAL_CLOSE", "/other-bucket/file.txt")
        self.assertTrue(pmm.handle_transfer_upload_failure(line, STREAM))
        self.assert_upload_failure(None, "Oracle")

    def test_no_path_counted_under_all_only(self):
        line = "Oracle.a1b2c3d4e5f6a7b8 PARTIAL_CLOSE BytesIn=100"
        self.assertTrue(pmm.handle_transfer_upload_failure(line, STREAM))
        self.lookup.assert_not_called()
        self.assert_upload_failure(None, "Oracle")

    def test_partner_lookup_error_counted_under_all_only(self):
        self.lookup.side_effect = RuntimeError("db down")
        pmm._bucket_partner_ids.clear()
        self.assertTrue(pmm.handle_transfer_upload_failure(json_line("PARTIAL_CLOSE", PATH), STREAM))
        self.assert_upload_failure(None, "Oracle")


class SubscriptionFilterPartialCloseTests(unittest.TestCase):
    """PARTIAL_CLOSE lines sent by the subscription filter are counted as upload failures,
    not as login failures."""

    @staticmethod
    def awslogs_event(messages):
        import base64
        import gzip
        payload = {
            "messageType": "DATA_MESSAGE",
            "logGroup": "/aws/transfer/s-0123456789abcdef0",
            "logStream": STREAM,
            "logEvents": [{"id": str(i), "message": m} for i, m in enumerate(messages)],
        }
        data = base64.b64encode(gzip.compress(json.dumps(payload).encode())).decode()
        return {"awslogs": {"data": data}}

    def setUp(self):
        self.metric = mock.patch.object(pmm, "put_partner_metric").start()
        mock.patch.object(pmm, "get_partner_name_for_bucket").start()
        mock.patch.dict(pmm._bucket_partner_ids, {BUCKET: "p1"}, clear=True).start()
        self.addCleanup(mock.patch.stopall)

    def test_json_and_text_partial_close_lines(self):
        event = self.awslogs_event([json_line("PARTIAL_CLOSE", PATH), text_line("PARTIAL_CLOSE", PATH)])
        pmm.handle_transfer_login_failures(event)
        names = [c.args[1] for c in self.metric.call_args_list]
        self.assertEqual(names, ["PartnerUploadFailures", "PartnerUploadFailures"])


if __name__ == "__main__":
    unittest.main()
