# Template substitution

Templates embed case-sensitive tokens in strings. Attribute names must start
with a letter or underscore and contain only ASCII letters, digits, or underscores.

## Supported forms

| Form | Meaning | Example |
| --- | --- | --- |
| `{ATTR::name}` | Substitute an attribute value. | `{ATTR::run_id}` |
| `{ATTR::name[index]}` | Select an array item using a zero-based integer index; negative indexes count from the end. | `{ATTR::files[0]}` |
| `{ATTR::name['key']}` | Select an object/dictionary value using a single-quoted key. Also supports Python object attributes. | `{ATTR::config['region']}` |
| `{ENV::NAME}` | Substitute an environment variable. | `{ENV::RUN_ID}` |
| `{ENV::NAME[index]}` | Select an item from a comma-separated environment variable. | `{ENV::REGIONS[1]}` |
| `{ATTR::name[]}` or `{ENV::NAME[]}` | Expand a collection into separate outputs, when expansion is enabled. | `{ATTR::files[]}` |

Object keys require single quotes; `[key]` and `["key"]` are not recognized.
Values referenced by template strings become strings; this does not stringify
the enclosing attribute map or unrelated JSON values.
Attribute lists used without an index are comma-joined
and currently must contain strings. Environment variables are split on commas
without trimming whitespace.

## Initialization namespaces — breaking, next major only

These corrections are unreleased and require the next major SDK version (exact
version TBD):

- Payload attribute strings resolve ENV only throughout nested maps/lists.
  ATTR scalar, indexed and iterator tokens remain literal; they are not looked
  up or validated, even when the referenced attribute is missing.
- Action attribute strings resolve ENV and ATTR using already initialized
  **payload** attributes. Action-local attributes are not a substitution source;
  conflicting local values do not shadow the payload for this pass.
- Non-string JSON values remain values. `Action.attributes` now decodes as
  `dict[str, Any]`, fixing issue #7's coercion to strings.
- No recursive/fixed-point attribute dependency resolver is introduced. ENV
  text containing ATTR tokens also remains literal during the ENV-only payload
  pass. This does not define additional recursive/index/iterator policies.

Direct `template_substitute` callers retain the existing defaults. The new
keyword-only `allow_attribute_substitution=True` is separate from
`allow_expansion`: setting it to false preserves all ATTR tokens, including
iterators when expansion is disabled, while ENV behavior is unchanged.
`allow_expansion=False` alone still permits ordinary ATTR substitution.

Migration: move payload ATTR expressions to consuming action/path strings or
precompute them while authoring payloads; review the final consumer value. An ENV
variable is not a general substitute for a derived expression. Consumers of action
attributes must handle their native JSON types and stringify only deliberately.
These changes must not silently ship as a tests-only patch/minor release.

## Expansion

The function returns a dictionary of output names and substituted strings.
Ordinary substitution keeps the original output name:

```python
template_substitute(
    "output", "results/{ATTR::run_id}.txt", {"run_id": "run-001"}, False
)
# {"output": "results/run-001.txt"}
```

Expansion appends `-index` for arrays or `-key` for dictionaries:

```python
template_substitute(
    "output", "{ATTR::files[]}.txt", {"files": ["a", "b"]}, True
)
# {"output-0": "a.txt", "output-1": "b.txt"}
```

- Different iterators expand left-to-right into every combination.
- Repeated occurrences of the same iterator use the same item.
- A one-item collection still adds a suffix; an empty collection produces no outputs.
- Strings are not expandable collections. An environment variable needs a comma
  to become a list.
- Using `[]` when expansion is disabled raises an error.

## Preservation and errors

- Unrecognized or malformed tokens remain unchanged.
- `{VAR::name}` and `{VAR::name[index]}` are preserved for later processing.
  `{VAR::name[]}` currently raises an error.
- Missing attributes, invalid indexes, missing object keys, and unsupported
  value types raise errors. An attribute set to `None` is treated as missing.
- Missing environment variables currently raise `AttributeError`, rather than
  the `KeyError` used for missing attributes.
- Ordinary substitution is a single pass: tokens introduced by an attribute
  value are not recursively substituted. Iterator expansion runs afterward.
