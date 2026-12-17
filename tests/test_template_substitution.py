from types import SimpleNamespace

import pytest

from cc.template_substitution import template_substitute


def test_substitutes_attribute():
    result = template_substitute(
        name="output",
        template="results/{ATTR::run_id}.txt",
        values={"run_id": "run-001"},
        allow_expansion=False,
    )

    assert result == {"output": "results/run-001.txt"}


@pytest.mark.parametrize(
    "template, values, expected",
    [
        pytest.param("", {}, "", id="empty-template"),
        pytest.param("literal/path.txt", {}, "literal/path.txt", id="no-tokens"),
        pytest.param("{ATTR::value}", {"value": 42}, "42", id="number"),
        pytest.param("{ATTR::value}", {"value": False}, "False", id="boolean"),
        pytest.param("{ATTR::value}", {"value": ""}, "", id="empty-string"),
        pytest.param("{ATTR::value}", {"value": ["a", "b"]}, "a,b", id="list"),
        pytest.param("{ATTR::value}", {"value": []}, "", id="empty-list"),
        pytest.param(
            "{ATTR::a}/{ATTR::b}/{ATTR::a}",
            {"a": "one", "b": "two"},
            "one/two/one",
            id="multiple-and-repeated-tokens",
        ),
        pytest.param("{ATTR::value[0]}", {"value": ["a", "b"]}, "a", id="list-index"),
        pytest.param("{ATTR::value[-1]}", {"value": ["a", "b"]}, "b", id="negative-index"),
        pytest.param("{ATTR::value[1]}", {"value": ("a", "b")}, "b", id="tuple-index"),
        pytest.param(
            "{ATTR::value['key']}", {"value": {"key": "a"}}, "a", id="mapping-key"
        ),
        pytest.param(
            "{ATTR::value['']}", {"value": {"": "a"}}, "a", id="empty-mapping-key"
        ),
        pytest.param(
            "{ATTR::value['key']}",
            {"value": SimpleNamespace(key="a")},
            "a",
            id="object-attribute",
        ),
        pytest.param(
            "{ATTR::value}",
            {"value": "{ATTR::other}", "other": "resolved"},
            "{ATTR::other}",
            id="ordinary-substitution-is-not-recursive",
        ),
    ],
)
def test_non_iterative_substitution(template, values, expected):
    assert template_substitute("output", template, values, False) == {"output": expected}


@pytest.mark.parametrize(
    "template",
    [
        "{}", "{unknown}", "{OTHER::value}", "{attr::value}",
        "{ATTR::}", "{ATTR::two words}", "{ATTR::value[abc]}",
        '{ATTR::value["key"]}', "{ATTR::value", "{VAR::value}", "{VAR::value[0]}",
    ],
)
def test_preserves_unrecognized_and_var_tokens(template):
    assert template_substitute("output", template, {}, False) == {"output": template}


@pytest.mark.parametrize(
    "template, value, allow_expansion, expected",
    [
        pytest.param(
            "{ENV::CC_TEST_TEMPLATE_VALUE}", "hello", False,
            {"output": "hello"}, id="scalar",
        ),
        pytest.param(
            "{ENV::CC_TEST_TEMPLATE_VALUE}", "", False,
            {"output": ""}, id="empty",
        ),
        pytest.param(
            "{ENV::CC_TEST_TEMPLATE_VALUE}", "a,b", False,
            {"output": "a,b"}, id="comma-separated",
        ),
        pytest.param(
            "{ENV::CC_TEST_TEMPLATE_VALUE[-1]}", "a,b", False,
            {"output": "b"}, id="index",
        ),
        pytest.param(
            "{ENV::CC_TEST_TEMPLATE_VALUE[]}", "a,b", True,
            {"output-0": "a", "output-1": "b"}, id="expand",
        ),
        pytest.param(
            "{ENV::CC_TEST_TEMPLATE_VALUE[]}", "a, b,", True,
            {"output-0": "a", "output-1": " b", "output-2": ""},
            id="preserve-whitespace-and-empty-items",
        ),
    ],
)
def test_environment_substitution(monkeypatch, template, value, allow_expansion, expected):
    monkeypatch.setenv("CC_TEST_TEMPLATE_VALUE", value)
    assert template_substitute("output", template, {}, allow_expansion) == expected


@pytest.mark.parametrize(
    "template, values, expected",
    [
        pytest.param(
            "{ATTR::items[]}", {"items": ["a", "b"]},
            {"output-0": "a", "output-1": "b"}, id="list",
        ),
        pytest.param(
            "{ATTR::items[]}", {"items": ("a", "b")},
            {"output-0": "a", "output-1": "b"}, id="tuple",
        ),
        pytest.param(
            "{ATTR::items[]}", {"items": {"west": "a", "east": "b"}},
            {"output-west": "a", "output-east": "b"}, id="mapping",
        ),
        pytest.param(
            "{ATTR::items[]}", {"items": ["a"]},
            {"output-0": "a"}, id="single-item-still-renames-key",
        ),
        pytest.param(
            "{ATTR::items[]}", {"items": []}, {}, id="empty-list",
        ),
        pytest.param(
            "{ATTR::items[]}", {"items": {}}, {}, id="empty-mapping",
        ),
        pytest.param(
            "{ATTR::items[]}", {"items": [[1, 2], [3]]},
            {"output-0": "1,2", "output-1": "3"}, id="nested-lists",
        ),
        pytest.param(
            "{ATTR::items[]}/{ATTR::items[]}", {"items": ["a", "b"]},
            {"output-0": "a/a", "output-1": "b/b"}, id="repeated-iterator",
        ),
        pytest.param(
            "{ATTR::regions[]}/{ATTR::runs[]}",
            {"regions": {"west": "w", "east": "e"}, "runs": [1, 2]},
            {
                "output-west-0": "w/1", "output-west-1": "w/2",
                "output-east-0": "e/1", "output-east-1": "e/2",
            },
            id="left-to-right-cartesian-product",
        ),
        pytest.param(
            "{ATTR::prefix}/{ATTR::items[]}/{VAR::runtime}",
            {"prefix": "results", "items": ["a", "b"]},
            {
                "output-0": "results/a/{VAR::runtime}",
                "output-1": "results/b/{VAR::runtime}",
            },
            id="mixed-substitution-expansion-and-preservation",
        ),
    ],
)
def test_iterator_expansion(template, values, expected):
    result = template_substitute("output", template, values, True)
    assert result == expected
    assert list(result) == list(expected)


@pytest.mark.parametrize(
    "template, values, allow_expansion, error, message",
    [
        pytest.param(
            "{ATTR::missing}", {}, False, KeyError, "No value found", id="missing-attribute"
        ),
        pytest.param(
            "{ATTR::value}", {"value": None}, False,
            KeyError, "No value found", id="none-attribute",
        ),
        pytest.param(
            "{ATTR::value[2]}", {"value": ["a"]}, False,
            IndexError, "Index out of range", id="index-out-of-range",
        ),
        pytest.param(
            "{ATTR::value[0]}", {"value": "abc"}, False,
            TypeError, "not indexable by integer", id="string-not-indexable",
        ),
        pytest.param(
            "{ATTR::value[0]}", {"value": {0: "a"}}, False,
            TypeError, "not indexable by integer", id="mapping-not-integer-indexable",
        ),
        pytest.param(
            "{ATTR::value['missing']}", {"value": {}}, False,
            KeyError, "not found", id="missing-mapping-key",
        ),
        pytest.param(
            "{ATTR::value['missing']}", {"value": SimpleNamespace()}, False,
            TypeError, "does not support string indexing", id="missing-object-attribute",
        ),
        pytest.param(
            "{ATTR::value[]}", {"value": ["a"]}, False,
            TypeError, "Expansion not allowed", id="expansion-disabled",
        ),
        pytest.param(
            "{ATTR::value[]}", {"value": "abc"}, True,
            TypeError, "not iterable", id="string-not-expandable",
        ),
        pytest.param(
            "{ATTR::value[]}", {"value": 42}, True,
            TypeError, "not iterable", id="number-not-expandable",
        ),
        pytest.param(
            "{ATTR::value[]}", {"value": {"a", "b"}}, True,
            TypeError, "not iterable", id="set-not-expandable",
        ),
    ],
)
def test_invalid_substitution(template, values, allow_expansion, error, message):
    with pytest.raises(error, match=message):
        template_substitute("output", template, values, allow_expansion)


# These proposed expectations expose inconsistencies; production behavior is unchanged.
@pytest.mark.xfail(strict=True, raises=AttributeError, reason="Missing ENV calls split on None")
def test_missing_environment_variable_raises_key_error(monkeypatch):
    monkeypatch.delenv("CC_TEST_TEMPLATE_MISSING", raising=False)
    with pytest.raises(KeyError, match="No value found"):
        template_substitute("output", "{ENV::CC_TEST_TEMPLATE_MISSING}", {}, False)


@pytest.mark.xfail(strict=True, raises=TypeError, reason="Non-iterative list join requires strings")
def test_numeric_list_substitution_stringifies_items():
    assert template_substitute("output", "{ATTR::items}", {"items": [1, 2]}, False) == {
        "output": "1,2"
    }


@pytest.mark.parametrize("allow_expansion", [False, True])
@pytest.mark.xfail(strict=True, raises=(TypeError, KeyError), reason="Expansion does not skip VAR")
def test_var_iterator_is_preserved(allow_expansion):
    template = "{VAR::runtime[]}"
    assert template_substitute("output", template, {}, allow_expansion) == {"output": template}


@pytest.mark.parametrize("allow_expansion", [False, True])
@pytest.mark.parametrize(
    "token",
    [
        "{ATTR::missing}", "{ATTR::missing[99]}", "{ATTR::missing['key']}",
        '{ATTR::missing["key"]}', "{ATTR::missing[]}", "{ATTR::value[99]}",
        "{ATTR::value['key']}", "{ATTR::value[]}",
    ],
)
def test_disabled_attribute_namespace_preserves_tokens(monkeypatch, token, allow_expansion):
    monkeypatch.setenv("CC_TEST_TEMPLATE_VALUE", "env")
    template = f"{token}/{{ENV::CC_TEST_TEMPLATE_VALUE}}/{token}"
    assert template_substitute(
        "output", template, {"value": 42}, allow_expansion,
        allow_attribute_substitution=False,
    ) == {"output": f"{token}/env/{token}"}


def test_disabled_attributes_do_not_disable_environment_expansion(monkeypatch):
    monkeypatch.setenv("CC_TEST_TEMPLATE_VALUE", "a,b")
    assert template_substitute(
        "output", "{ATTR::missing[]}/{ENV::CC_TEST_TEMPLATE_VALUE[]}", {}, True,
        allow_attribute_substitution=False,
    ) == {"output-0": "{ATTR::missing[]}/a", "output-1": "{ATTR::missing[]}/b"}


def test_env_introduced_attribute_tokens_stay_literal_when_disabled(monkeypatch):
    value = "{ATTR::missing}/{ATTR::missing[]}"
    monkeypatch.setenv("CC_TEST_TEMPLATE_VALUE", value)
    assert template_substitute(
        "output", "{ENV::CC_TEST_TEMPLATE_VALUE}", {}, False,
        allow_attribute_substitution=False,
    ) == {"output": value}


def test_explicit_attribute_permission_matches_default():
    for allow_expansion, template, values in [
        (False, "{ATTR::value}", {"value": "resolved"}),
        (True, "{ATTR::value[]}", {"value": ["a", "b"]}),
    ]:
        assert template_substitute(
            "output", template, values, allow_expansion,
            allow_attribute_substitution=True,
        ) == template_substitute("output", template, values, allow_expansion)
