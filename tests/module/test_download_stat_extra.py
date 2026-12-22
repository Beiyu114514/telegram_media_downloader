"""Extra tests for module.download_stat."""

import asyncio
import time
import unittest
from unittest import mock

import module.download_stat as ds
from module.download_stat import (
    TASK_STATUS_COMPLETED,
    TASK_STATUS_FAILED,
    TASK_STATUS_SKIPPED,
    DownloadState,
    _create_minimal_stat_locked,
    _mark_task_completed_locked,
    mark_download_finished,
    update_download_status,
)


class _Node:
    def __init__(self, chat_id=1, task_id=1):
        self.chat_id = chat_id
        self.task_id = task_id
        self.is_stop_transmission = False


class _Client:
    def __init__(self):
        self.stop_transmission = mock.Mock()


class DownloadStatExtraTestCase(unittest.TestCase):
    def setUp(self):
        with ds._lock:  # pylint: disable=protected-access
            ds._download_result.clear()  # pylint: disable=protected-access
            ds._completed_order.clear()  # pylint: disable=protected-access
            ds._total_download_speed = 0  # pylint: disable=protected-access
            ds._total_download_size = 0  # pylint: disable=protected-access
            ds._last_download_time = (
                time.time() - 10
            )  # pylint: disable=protected-access
            ds._download_state = (
                DownloadState.Downloading
            )  # pylint: disable=protected-access

    def test_mark_finished_edge_cases(self):
        mark_download_finished(1, 2, "invalid")
        self.assertEqual(ds.get_download_result(), {})

        mark_download_finished(
            1,
            2,
            TASK_STATUS_COMPLETED,
            file_name="f.mp4",
            file_path="/tmp/f.mp4",
            total_size=10,
        )
        self.assertEqual(
            ds.get_download_result()[1][2]["status"], TASK_STATUS_COMPLETED
        )
        # second call is a no-op
        _mark_task_completed_locked(1, 2)
        _mark_task_completed_locked(999, 1)
        self.assertEqual(
            ds.get_download_result()[1][2]["status"], TASK_STATUS_COMPLETED
        )

        mark_download_finished(1, 3, TASK_STATUS_FAILED, total_size=5)
        self.assertEqual(ds.get_download_result()[1][3]["status"], TASK_STATUS_FAILED)
        mark_download_finished(1, 4, TASK_STATUS_SKIPPED)
        self.assertEqual(ds.get_download_result()[1][4]["status"], TASK_STATUS_SKIPPED)

    def test_mark_completed_clamps_partial_size(self):
        _create_minimal_stat_locked(
            2, 5, file_name="a.mp4", total_size=100, down_byte=20
        )
        mark_download_finished(2, 5, TASK_STATUS_COMPLETED, total_size=100)
        stat = ds.get_download_result()[2][5]
        self.assertEqual(stat["down_byte"], 100)
        self.assertEqual(stat["status"], TASK_STATUS_COMPLETED)

    def test_minimal_stat_defaults(self):
        stat = _create_minimal_stat_locked(3, 6)
        self.assertEqual(stat["down_byte"], 0)
        self.assertEqual(stat["file_name"], "")
        self.assertEqual(stat["status"], ds.TASK_STATUS_DOWNLOADING)

    def test_eviction_removes_empty_chat(self):
        with mock.patch.object(ds, "MAX_COMPLETED_TASKS", 1):
            asyncio.run(
                update_download_status(
                    10, 10, 1, "a", time.time() - 1, _Node(1), _Client()
                )
            )
            asyncio.run(
                update_download_status(
                    10, 10, 2, "b", time.time() - 1, _Node(2), _Client()
                )
            )
        result = ds.get_download_result()
        self.assertNotIn(1, result)
        self.assertIn(2, result)

    def test_update_existing_task_and_completion(self):
        node = _Node(10, task_id=7)
        client = _Client()
        start = time.time() - 5
        with mock.patch.object(ds.time, "time", return_value=100.0):
            asyncio.run(update_download_status(10, 100, 1, "f", start, node, client))
        with mock.patch.object(ds.time, "time", return_value=102.0):
            asyncio.run(update_download_status(100, 100, 1, "f", start, node, client))
        stat = ds.get_download_result()[10][1]
        self.assertEqual(stat["down_byte"], 100)
        self.assertEqual(stat["status"], TASK_STATUS_COMPLETED)
        self.assertGreaterEqual(stat["download_speed"], 0)

        # late callback on a completed task is ignored
        with mock.patch.object(ds.time, "time", return_value=103.0):
            asyncio.run(update_download_status(120, 0, 1, "f", start, node, client))
        self.assertEqual(ds.get_download_result()[10][1]["down_byte"], 100)

    def test_paused_state_and_stop_signal(self):
        node = _Node(11, task_id=1)
        node.is_stop_transmission = True
        client = _Client()
        ds.set_download_state(DownloadState.StopDownload)

        asyncio.run(
            update_download_status(5, 100, 1, "f", time.time() - 1, node, client)
        )
        # Non-blocking pause: calls stop_transmission and returns immediately.
        self.assertGreaterEqual(client.stop_transmission.call_count, 2)
        self.assertNotIn(11, ds.get_download_result())

    def test_reset_task_stat_clears_terminal_and_allows_retry_progress(self):
        node = _Node(21, task_id=3)
        client = _Client()
        mark_download_finished(21, 5, TASK_STATUS_FAILED, error="boom")
        ds.request_task_pause(21, 5, paused_by="task")
        ds.reset_task_stat(21, 5)

        self.assertNotIn(21, ds.get_download_result())
        self.assertFalse(ds.is_task_paused(21, 5))
        asyncio.run(
            update_download_status(
                25, 100, 5, "retry.mp4", time.time() - 1, node, client
            )
        )
        stat = ds.get_download_result()[21][5]
        self.assertEqual(stat["status"], ds.TASK_STATUS_DOWNLOADING)
        self.assertEqual(stat["down_byte"], 25)
        self.assertNotIn("error", stat)

    def test_clear_task_pause_and_progress_restore_downloading(self):
        node = _Node(22, task_id=4)
        client = _Client()
        ds.mark_download_paused(22, 7, paused_by="task", down_byte=10, total_size=100)
        self.assertTrue(ds.is_task_paused(22, 7))

        ds.clear_task_pause(22, 7)
        self.assertFalse(ds.is_task_paused(22, 7))
        stat = ds.get_download_result()[22][7]
        self.assertEqual(stat["status"], ds.TASK_STATUS_DOWNLOADING)
        self.assertNotIn("paused_by", stat)

        # Even if a paused stat remains in memory without a pause flag, new progress restores downloading.
        with ds._lock:  # pylint: disable=protected-access
            ds._download_result[22][7]["status"] = ds.TASK_STATUS_PAUSED
            ds._download_result[22][7]["paused_by"] = "global"
            ds._download_result[22][7]["error"] = "stale"
        asyncio.run(
            update_download_status(50, 100, 7, "r.mp4", time.time() - 2, node, client)
        )
        stat = ds.get_download_result()[22][7]
        self.assertEqual(stat["status"], ds.TASK_STATUS_DOWNLOADING)
        self.assertNotIn("paused_by", stat)
        self.assertNotIn("error", stat)

    def test_request_task_cancel_clears_pause_marker(self):
        ds.mark_download_paused(23, 9, paused_by="task", down_byte=10, total_size=100)
        self.assertTrue(ds.request_task_cancel(23, 9))
        self.assertFalse(ds.is_task_paused(23, 9))
        self.assertEqual(ds.get_download_result()[23][9]["status"], TASK_STATUS_SKIPPED)

    def test_baseline_does_not_spike_speed_and_stale_speed_decays_to_zero(self):
        with ds._lock:  # pylint: disable=protected-access
            ds._global_speed_samples.clear()
            ds._last_global_delta_mono = 0.0
            ds._global_window_start_mono = 0.0
            ds._global_last_chunk_gap = 0.0

        node = _Node(30, task_id=9)
        client = _Client()
        # Resumed 500 MB offset with is_baseline=True must report 0 B/s.
        with mock.patch.object(ds.time, "monotonic", return_value=100.0):
            asyncio.run(
                update_download_status(
                    500 * 1024 * 1024,
                    600 * 1024 * 1024,
                    1,
                    "big.mp4",
                    90.0,
                    node,
                    client,
                    is_baseline=True,
                )
            )
            snap, _, total_speed = ds.get_download_snapshot()
        self.assertEqual(total_speed, 0)
        self.assertEqual(snap[30][1]["download_speed"], 0)
        self.assertEqual(snap[30][1]["down_byte"], 500 * 1024 * 1024)
        self.assertNotIn("_speed_samples", snap[30][1])

        # Downloading +1 MiB over 2s reports ~512 KB/s, matching global and task.
        with mock.patch.object(ds.time, "monotonic", return_value=102.0):
            asyncio.run(
                update_download_status(
                    501 * 1024 * 1024,
                    600 * 1024 * 1024,
                    1,
                    "big.mp4",
                    90.0,
                    node,
                    client,
                )
            )
            snap2, _, total_speed2 = ds.get_download_snapshot()
        self.assertEqual(total_speed2, 512 * 1024)
        self.assertEqual(snap2[30][1]["download_speed"], 512 * 1024)

        # After SPEED_STALE_SECONDS with no new chunks, both decay cleanly to 0.
        with mock.patch.object(
            ds.time, "monotonic", return_value=102.0 + ds.SPEED_STALE_SECONDS
        ):
            snap3, _, total_speed3 = ds.get_download_snapshot()
        self.assertEqual(total_speed3, 0)
        self.assertEqual(snap3[30][1]["download_speed"], 0)
