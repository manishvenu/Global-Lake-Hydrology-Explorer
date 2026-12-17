import pytest

from GLHE.CALCITE import pubsub, events


class TestPubSub:
    def test_pubsub(self):
        self.subscribe_event()
        self.publish_event()
        assert "TestEvent" in pubsub.EventBus.topics

    def recieve_event(self, msg):
        assert msg.name == "Test Message"

    def subscribe_event(self):
        pubsub.EventBus.Subscribe(pubsub.EventBus, "TestEvent", self.recieve_event)

    def publish_event(self):
        pubsub.EventBus.Publish(pubsub.EventBus, events.TestEvent("Test Message"))


class TestUnsubscribe:
    @pytest.fixture(autouse=True)
    def _fresh_bus(self, monkeypatch):
        # EventBus.topics is class-level: other tests' subscribers would fire here
        monkeypatch.setattr(pubsub.EventBus, "topics", {})

    def test_unsubscribe_removes_subscription(self):
        received = []
        sub = pubsub.EventBus.Subscribe(
            pubsub.EventBus, "TestEvent", received.append
        )
        pubsub.EventBus.Publish(pubsub.EventBus, events.TestEvent("one"))
        assert len(received) == 1

        pubsub.EventBus.Unsubscribe(pubsub.EventBus, sub)
        assert sub not in pubsub.EventBus.topics["TestEvent"]
        pubsub.EventBus.Publish(pubsub.EventBus, events.TestEvent("two"))
        assert len(received) == 1

    def test_unsubscribe_twice_is_harmless(self):
        sub = pubsub.EventBus.Subscribe(pubsub.EventBus, "TestEvent", print)
        pubsub.EventBus.Unsubscribe(pubsub.EventBus, sub)
        pubsub.EventBus.Unsubscribe(pubsub.EventBus, sub)
