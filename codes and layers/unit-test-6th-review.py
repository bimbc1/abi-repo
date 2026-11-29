"""Review #6: checks that process-manifest-metadata.py reads Transfer Family log lines
in both formats (JSON and text):
  * CLOSE (upload finished)  -> is_close_line_for_path
  * PARTIAL_CLOSE (upload failed) -> parse_partial_close_line

No AWS access is needed. Run from the folder that contains process-manifest-metadata.py:
    python unit_test.py -v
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

PATH = "/partner-bucket/BATCH01_Received_Report.txt"


def json_line(activity, path=PATH, user="Oracle"):
    return json.dumps({"activity-type": activity, "path": path, "user": user, "bytes-in": 100})


def text_line(activity, path=PATH, user="Oracle"):
    return f"{user}.a1b2c3d4e5f6a7b8 {activity} Path={path} BytesIn=100"


class CloseLineTests(unittest.TestCase):
    """CLOSE = upload finished."""

    def test_json_close(self):
        self.assertTrue(pmm.is_close_line_for_path(json_line("CLOSE"), PATH))

    def test_text_close(self):
        self.assertTrue(pmm.is_close_line_for_path(text_line("CLOSE"), PATH))

    def test_json_partial_close_is_not_close(self):
        self.assertFalse(pmm.is_close_line_for_path(json_line("PARTIAL_CLOSE"), PATH))

    def test_text_partial_close_is_not_close(self):
        self.assertFalse(pmm.is_close_line_for_path(text_line("PARTIAL_CLOSE"), PATH))


class PartialCloseLineTests(unittest.TestCase):
    """PARTIAL_CLOSE = upload failed. Returns (is_partial_close, user, path)."""

    def test_json_partial_close(self):
        self.assertEqual(pmm.parse_partial_close_line(json_line("PARTIAL_CLOSE")), (True, "Oracle", PATH))

    def test_text_partial_close(self):
        self.assertEqual(pmm.parse_partial_close_line(text_line("PARTIAL_CLOSE")), (True, "Oracle", PATH))

    def test_json_close_is_not_partial_close(self):
        self.assertEqual(pmm.parse_partial_close_line(json_line("CLOSE")), (False, None, None))

    def test_text_close_is_not_partial_close(self):
        self.assertEqual(pmm.parse_partial_close_line(text_line("CLOSE")), (False, None, None))


if __name__ == "__main__":
    unittest.main()
