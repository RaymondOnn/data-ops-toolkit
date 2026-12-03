from metaclasses.singleton import Singleton


def test_singleton_instance_uniqueness():
    """GIVEN a class inheriting from Singleton
    WHEN multiple instances are instantiated
    THEN they refer to the exact same memory object (reference equality)
    """

    class ConfigManager(Singleton):
        def __init__(self):
            if not self._initialized:
                self.val = 42
                self._initialized = True

    ConfigManager.reset()

    instance1 = ConfigManager()
    instance2 = ConfigManager()

    assert instance1 is instance2
    assert instance1.val == 42


def test_singleton_reset_behavior():
    """GIVEN an active Singleton instance
    WHEN reset is called followed by a new instantiation
    THEN a fresh instance is created with uninitialized or re-initialized state
    """

    class SessionState(Singleton):
        pass

    SessionState.reset()
    inst1 = SessionState()

    SessionState.reset()
    inst2 = SessionState()

    assert inst1 is not inst2
