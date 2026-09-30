from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import main as kpi


class MainRuntimeSafetyTests(unittest.TestCase):
    def tearDown(self) -> None:
        kpi._CI_CACHE_DIRTY.clear()
        with kpi._CI_CACHE_LOCK:
            kpi._CI_BY_BZ_CACHE.clear()
        with kpi._GOCDB_LOCK:
            kpi._GOCDB_RESPONSE_CACHE.clear()

    def test_implicit_ci_window_is_bucketed(self) -> None:
        first_start, first_end = kpi._resolve_ci_window(kpi.CIRequest(lat=45.0, lon=7.0))
        second_start, second_end = kpi._resolve_ci_window(kpi.CIRequest(lat=45.0, lon=7.0))

        self.assertEqual((first_start, first_end), (second_start, second_end))
        self.assertEqual(int((first_start + kpi.timedelta(hours=1)).timestamp()) % kpi.CI_CACHE_WINDOW_BUCKET_S, 0)

    def test_explicit_ci_time_is_not_bucketed(self) -> None:
        requested = datetime(2026, 9, 30, 12, 3, 47, tzinfo=timezone.utc)
        start, end = kpi._resolve_ci_window(kpi.CIRequest(lat=45.0, lon=7.0, time=requested))

        self.assertEqual(start, requested - kpi.timedelta(hours=1))
        self.assertEqual(end, requested + kpi.timedelta(hours=2))

    def test_ci_response_marks_cache_dirty_without_synchronous_disk_write(self) -> None:
        payload = {"value": 100.0, "end": "2026-09-30T12:00:00Z", "zone": "TEST", "valid": True}
        with (
            patch.object(kpi, "_cache_region_token", return_value=("region:test", "TEST", "EIC")),
            patch.object(kpi, "wattnet_fetch", return_value=payload),
            patch.object(kpi, "_persist_ci_cache_to_disk", side_effect=AssertionError("synchronous write")),
        ):
            response = kpi._compute_ci_response(kpi.CIRequest(lat=45.0, lon=7.0))

        self.assertEqual(response.ci_gco2_per_kwh, 100.0)
        self.assertTrue(kpi._CI_CACHE_DIRTY.is_set())

    def test_gocdb_sessions_are_request_local(self) -> None:
        first = kpi._new_gocdb_session()
        second = kpi._new_gocdb_session()
        try:
            self.assertIsNot(first, second)
        finally:
            first.close()
            second.close()

    def test_gocdb_result_is_cached(self) -> None:
        expected = {"lat": 45.0, "lon": 7.0, "pue": 1.2}
        with patch.object(kpi, "_gocdb_fetch_site_uncached", return_value=expected) as fetch:
            self.assertEqual(kpi.gocdb_fetch_site("TEST-SITE"), expected)
            self.assertEqual(kpi.gocdb_fetch_site("test-site"), expected)

        fetch.assert_called_once_with("TEST-SITE")

    def test_source_does_not_log_complete_bearer_tokens(self) -> None:
        source = Path(kpi.__file__).read_text(encoding="utf-8")
        self.assertNotIn("print(WATTNET_TOKEN)", source)
        self.assertNotIn("print(f\"Token: {raw_auth_header}\")", source)
        self.assertNotIn("print(f\"Authorization header: {raw_auth_header}\")", source)


if __name__ == "__main__":
    unittest.main()
