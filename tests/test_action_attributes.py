from io import BytesIO
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cc.plugin_manager import Action, Payload, PluginManager
from cc import plugin_manager


def action_data(attributes):
    return {
        "name": "check", "type": "fixture", "description": "",
        "attributes": attributes, "stores": [], "inputs": [], "outputs": [],
    }


def payload_data(attributes, actions):
    return {
        "attributes": attributes, "actions": actions,
        "stores": [], "inputs": [], "outputs": [],
    }


@pytest.mark.parametrize("value", [
    "string", "", 42, 1.5, True, False, None, [], {},
    [1, True, None, {"nested": ["text", False]}],
    {"nested": [1.5, None, True, [], {}]},
])
def test_action_json_decode_and_serialization_preserve_values(value):
    data = action_data({"value": value})
    direct = Action.from_json(json.dumps(data))
    nested = Payload.from_json(json.dumps(payload_data({}, [data]))).actions[0]
    for action in (direct, nested):
        assert type(action.attributes["value"]) is type(value)
        # JSON comparison distinguishes booleans from equal-valued Python numbers.
        assert json.dumps(action.attributes, sort_keys=True) == json.dumps(
            {"value": value}, sort_keys=True
        )
        encoded = action.to_json()
        assert json.loads(encoded) == data
        decoded = Action.from_json(encoded)
        assert type(decoded.attributes["value"]) is type(value)
        assert decoded.attributes == action.attributes
        assert json.loads(json.dumps(action.to_json_serializable())) == data


@pytest.mark.parametrize("reverse_payload_order", [False, True])
def test_initialization_attribute_namespaces(monkeypatch, reverse_payload_order):
    for key, value in {
        "CC_MANIFEST_ID": "manifest", "CC_PAYLOAD_ID": "payload",
        "CC_ROOT": "/fixtures", "CC_AWS_S3_BUCKET": "unused",
        "CC_LOGGING_LEVEL": "ERROR", "CC_TEST_ACTION_ENV": "98765432",
        "CC_TEST_ATTR_LITERAL": "{ATTR::missing}/{ATTR::missing[]}",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("CC_TEST_UNUSED_ENV", raising=False)
    attrs = {
        "scalar": "{ATTR::source}", "indexed": "{ATTR::missing[99]}",
        "keyed": "{ATTR::missing['key']}", "iterator": "{ATTR::missing[]}",
        "source": "{ENV::CC_TEST_ACTION_ENV}",
        "literal": "{ENV::CC_TEST_ATTR_LITERAL}",
        "payload_only": "untouched",
        "nested": {
            "strings": ["{ENV::CC_TEST_ACTION_ENV}/{ENV::CC_TEST_ACTION_ENV}",
                        "{ATTR::missing}", "{ATTR::missing[]}", "{ATTR::missing[99]}"],
            "primitives": [7, 1.5, True, False, None, {}, []],
        },
    }
    if reverse_payload_order:
        attrs = dict(reversed(list(attrs.items())))
    local = {
        "source": "LOCAL",
        "message": "{ATTR::source}/{ENV::CC_TEST_ACTION_ENV}/{ATTR::source}",
        "nested": {
            "source": "NESTED LOCAL",
            "strings": ["{ATTR::source}/{ENV::CC_TEST_ACTION_ENV}"],
            "primitives": [7, 1.5, True, False, None, {}, []],
        },
    }
    data = payload_data(attrs, [action_data(local)])
    reader = Mock(return_value=BytesIO(json.dumps(data).encode()))
    factory = Mock(return_value=SimpleNamespace(get_object=reader))
    monkeypatch.setattr(plugin_manager.filesapi, "NewS3FileStore", factory)
    payload = PluginManager().get_payload()
    factory.assert_called_once_with("CC", bucket="unused")
    reader.assert_called_once_with("/fixtures/payload/payload")
    expected_payload = {
        **attrs, "source": "98765432",
        "literal": "{ATTR::missing}/{ATTR::missing[]}",
        "nested": {
            "strings": ["98765432/98765432", "{ATTR::missing}",
                        "{ATTR::missing[]}", "{ATTR::missing[99]}"],
            "primitives": [7, 1.5, True, False, None, {}, []],
        },
    }
    expected_action = {
        **local, "message": "98765432/98765432/98765432",
        "nested": {
            **local["nested"], "strings": ["98765432/98765432"],
        },
    }
    assert payload.attributes == expected_payload
    assert payload.actions[0].attributes == expected_action
    assert payload.attributes is not payload.actions[0].attributes
    assert "payload_only" not in payload.actions[0].attributes
    assert attrs["source"] == "{ENV::CC_TEST_ACTION_ENV}"
    assert local["message"] == "{ATTR::source}/{ENV::CC_TEST_ACTION_ENV}/{ATTR::source}"
