"""Priority constants and helper functions.

Priority levels:
- 1 (highest): VIP / critical tasks
- 2-5 (normal): Standard tasks
- 6-10 (lowest): Background / batch tasks

Preemption decisions are made by the Dispatcher using these constants.
"""

# Minimum priority difference required for preemption.
# e.g., priority 1 can preempt priority 3+ (diff >= 2)
MIN_PREEMPT_DIFF: int = 2


def topic_for_priority(priority: int) -> str:
    """Map a numeric priority to a Kafka topic name.

    Args:
        priority: 1-10 priority level.

    Returns:
        Topic name string.
    """
    if priority <= 1:
        return "backtest.tasks.high"
    elif priority <= 5:
        return "backtest.tasks.normal"
    else:
        return "backtest.tasks.low"


def priority_from_topic(topic: str) -> int:
    """Infer approximate priority from topic name.

    Returns:
        Representative priority: 1 for high, 5 for normal, 8 for low.
    """
    if "high" in topic:
        return 1
    elif "normal" in topic:
        return 5
    else:
        return 8
