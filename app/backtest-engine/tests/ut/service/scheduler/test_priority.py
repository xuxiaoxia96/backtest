"""Unit tests for priority module — free functions and constants."""

import pytest

from backtest_engine.service.scheduler.priority import (
    MIN_PREEMPT_DIFF,
    priority_from_topic,
    topic_for_priority,
)


class TestMinPreemptDiff:
    def test_value(self):
        assert MIN_PREEMPT_DIFF == 2


class TestTopicForPriority:
    def test_priority_1_maps_to_high(self):
        assert topic_for_priority(1) == "backtest.tasks.high"

    def test_priority_0_maps_to_high(self):
        assert topic_for_priority(0) == "backtest.tasks.high"

    def test_priority_5_maps_to_normal(self):
        assert topic_for_priority(5) == "backtest.tasks.normal"

    def test_priority_3_maps_to_normal(self):
        assert topic_for_priority(3) == "backtest.tasks.normal"

    def test_priority_6_maps_to_low(self):
        assert topic_for_priority(6) == "backtest.tasks.low"

    def test_priority_10_maps_to_low(self):
        assert topic_for_priority(10) == "backtest.tasks.low"


class TestPriorityFromTopic:
    def test_high_returns_1(self):
        assert priority_from_topic("backtest.tasks.high") == 1

    def test_normal_returns_5(self):
        assert priority_from_topic("backtest.tasks.normal") == 5

    def test_low_returns_8(self):
        assert priority_from_topic("backtest.tasks.low") == 8

    def test_unknown_returns_8(self):
        assert priority_from_topic("backtest.tasks.unknown") == 8
