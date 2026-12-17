=======
History
=======

Unreleased — next major (exact version TBD)
---------------------------------------------

* **BREAKING:** payload attribute initialization now resolves ENV only and
  preserves every ATTR form in nested maps/lists. Action attributes resolve
  ENV and ATTR from initialized payload attributes, not local action values.
  Move payload/local ATTR expressions into consuming action/path strings using
  payload sources, or precompute them during payload authoring. No recursive or
  fixed-point resolver is introduced. Related issue #5:
  https://github.com/USACE-Cloud-Compute/cc-py-sdk/issues/5#issuecomment-7821582992
* **BREAKING:** action JSON decoding now preserves numbers, booleans, null,
  lists and objects instead of coercing them into strings (issue #7):
  https://github.com/USACE-Cloud-Compute/cc-py-sdk/issues/7
  Update consumers to use native values; stringify explicitly where required.
  Do not parse Python-repr strings as JSON or use eval.
* Both corrections are unreleased; a separate production-fix PR is recommended.
  The existing tests/documentation review remains PR #6:
  https://github.com/USACE-Cloud-Compute/cc-py-sdk/pull/6
  They require a major release and must not be backported as patch/minor fixes.
  The direct substitution helper keeps its existing defaults; its new namespace
  permission is independent of expansion. Existing missing-ENV, numeric-list and
  VAR-iterator template limitations are unchanged.

0.1.0 (2024-11-08)
------------------

* First release on PyPI.
