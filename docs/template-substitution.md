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
Values become strings. Attribute lists used without an index are comma-joined
and currently must contain strings. Environment variables are split on commas
without trimming whitespace.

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
