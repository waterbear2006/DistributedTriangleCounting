import json
import tempfile
import unittest
from pathlib import Path

from experiments.member_b_metrics import parse_event_log


class TestEventMetrics(unittest.TestCase):
    def events(self):
        return [
            {"Event": "SparkListenerApplicationStart", "App ID": "test-app"},
            {"Event": "SparkListenerJobStart", "Job ID": 2,
             "Properties": {"spark.jobGroup.id": "measure:test"}},
            {"Event": "SparkListenerStageSubmitted", "Stage Info": {"Stage ID": 3},
             "Properties": {"spark.jobGroup.id": "measure:test"}},
            {"Event": "SparkListenerTaskEnd", "Stage ID": 3,
             "Task End Reason": {"Reason": "Success"},
             "Task Info": {"Task ID": 9, "Index": 0, "Launch Time": 100, "Finish Time": 150},
             "Task Metrics": {"Executor Run Time": 40,
                              "Shuffle Read Metrics": {"Remote Bytes Read": 7, "Local Bytes Read": 11},
                              "Shuffle Write Metrics": {"Shuffle Bytes Written": 19}}},
            {"Event": "SparkListenerStageCompleted", "Stage Info": {
                "Stage ID": 3, "Submission Time": 90, "Completion Time": 160}},
            {"Event": "SparkListenerJobEnd", "Job ID": 2,
             "Job Result": {"Result": "JobSucceeded"}},
            {"Event": "SparkListenerApplicationEnd"}]

    def parse(self, events):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "events.json"
            path.write_text("\n".join(map(json.dumps, events)))
            return parse_event_log(path)

    def test_real_bytes_and_stage_time(self):
        summary, tasks, stages = self.parse(self.events())
        row = summary["measure:test"]
        self.assertEqual(row["shuffle_read_bytes"], 18)
        self.assertEqual(row["shuffle_write_bytes"], 19)
        self.assertEqual(tasks[0]["duration_ms"], 50)
        self.assertEqual(stages[0]["stage_wall_ms"], 70)

    def test_reject_incomplete_or_failed_jobs(self):
        with self.assertRaises(ValueError):
            self.parse(self.events()[:-1])
        events = self.events()
        events[-2]["Job Result"]["Result"] = "JobFailed"
        with self.assertRaises(ValueError):
            self.parse(events)

    def test_keep_failed_task_cost(self):
        events = self.events()
        failed = dict(events[3], **{"Task End Reason": {"Reason": "ExceptionFailure"}})
        events.insert(3, failed)
        summary, _, _ = self.parse(events)
        self.assertEqual(summary["measure:test"]["failed_tasks"], 1)
        self.assertEqual(summary["measure:test"]["shuffle_write_bytes"], 38)


if __name__ == "__main__":
    unittest.main()
