import threading
import time

from metaclasses.eventbus import EventBus


def test_eventbus_notify_and_wait():
    """GIVEN an instantiated EventBus
    WHEN notify is called from a separate worker thread after a slight delay
    THEN the waiting thread unblocks successfully and returns True within the timeout window
    """
    bus = EventBus()

    def worker():
        time.sleep(0.05)
        bus.notify()

    t = threading.Thread(target=worker)
    t.start()

    start_time = time.monotonic()
    signaled = bus.wait(timeout=1.0)
    duration = time.monotonic() - start_time
    t.join()

    assert signaled is True
    # Assert boundary condition ensuring it waited for the notification rather than timing out completely
    assert duration < 0.5


def test_eventbus_wait_timeout_clears_event():
    """GIVEN an EventBus where no notification is sent
    WHEN wait is invoked with a short timeout
    THEN it times out returning False and ensures internal state is cleared
    """
    bus = EventBus()
    signaled = bus.wait(timeout=0.01)

    assert signaled is False
    # Verify subsequent wait behaves cleanly without leftover flags
    assert bus.wait(timeout=0.01) is False
