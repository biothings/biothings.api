import json

import pytest

from biothings.web.options import OptionError, OptionSet, Validator


def test_01():
    vld = Validator({"enum": ("json", "html", "yaml")})
    vld.validate("json")
    vld.validate("html")
    with pytest.raises(OptionError):
        vld.validate("json-ld")


def test_02():
    vld = Validator({})
    vld.validate("json")
    vld.validate("json-ld")
    vld.validate("json-ld-ld")


def test_03():
    vld = Validator({"max": 3})
    vld.validate(3)
    vld.validate(-3)
    vld.validate((1, 2, 3))
    with pytest.raises(OptionError):
        vld.validate(5)
    with pytest.raises(OptionError):
        vld.validate((1, 2, 3, 4))
    with pytest.raises(OptionError):
        vld.validate([1, 2, 3, 4, 5])


@pytest.mark.parametrize("bound", ["min", "max"])
@pytest.mark.parametrize("limit", [-1, 0, 1])
def test_numeric_bounds_are_inclusive(bound, limit):
    vld = Validator({bound: limit})
    in_bounds = limit + 1 if bound == "min" else limit - 1
    out_of_bounds = limit - 1 if bound == "min" else limit + 1
    assert vld.validate(limit) == limit
    assert vld.validate(in_bounds) == in_bounds
    with pytest.raises(OptionError) as err:
        vld.validate(out_of_bounds)
    assert err.value.info[bound] == limit
    assert type(err.value.info[bound]) is int


def test_zero_max_requires_empty_list():
    vld = Validator({"max": 0})
    assert vld.validate([]) == []
    with pytest.raises(OptionError) as err:
        vld.validate([1])
    assert err.value.info["max"] == 0
    assert err.value.info["size"] == 1


def test_false_bound_remains_disabled_without_mutating_attribute():
    vld_max = Validator({"max": False})
    vld_min = Validator({"min": False})
    assert vld_max.max is False
    assert vld_min.min is False
    assert vld_max.validate(1) == 1
    assert vld_min.validate(-1) == -1


def test_optionset_parse_preserves_zero_validation_fields():
    opts = OptionSet(
        {
            "GET": {
                "lower": {"type": int, "min": 0},
                "upper": {"type": int, "max": 0},
                "pos": {"type": float, "min": 1},
                "items": {"type": list, "min": 1},
            }
        }
    )

    with pytest.raises(OptionError) as low_err:
        opts.parse("GET", (None, {"lower": "-1"}))
    assert low_err.value.info["keyword"] == "lower"
    assert low_err.value.info["min"] == 0
    assert type(low_err.value.info["min"]) is int
    assert low_err.value.info["num"] == -1

    with pytest.raises(OptionError) as high_err:
        opts.parse("GET", (None, {"upper": "1"}))
    assert high_err.value.info["keyword"] == "upper"
    assert high_err.value.info["max"] == 0
    assert type(high_err.value.info["max"]) is int
    assert high_err.value.info["num"] == 1

    with pytest.raises(OptionError) as zero_num_err:
        opts.parse("GET", (None, {"pos": "0.0"}))
    assert zero_num_err.value.info["num"] == 0.0
    assert type(zero_num_err.value.info["num"]) is float

    with pytest.raises(OptionError) as empty_list_err:
        opts.parse("GET", (None, {"items": ""}))
    assert empty_list_err.value.info["size"] == 0
    assert type(empty_list_err.value.info["size"]) is int


def test_simplify_preserves_only_numeric_zero_bound_fields():
    err = OptionError(reason=None, keyword="x", min=0, max=False, other=0)
    err.simplify()
    assert err.info == {"keyword": "x", "min": 0}
    assert type(err.info["min"]) is int


@pytest.mark.parametrize("bound", ["min", "max"])
def test_optionset_parse_rejects_unorderable_complex_with_serializable_error(bound):
    opts = OptionSet({"GET": {"z": {"type": complex, bound: 0}}})
    with pytest.raises(OptionError) as err:
        opts.parse("GET", (None, {"z": "1j"}))
    assert err.value.info["keyword"] == "z"
    assert err.value.info[bound] == 0
    assert "reason" in err.value.info
    json.dumps(err.value.info)


def test_orderable_complex_subclass_still_validates():
    class OrderedComplex(complex):
        def __lt__(self, other):
            return self.real < other

        def __gt__(self, other):
            return self.real > other

    val = OrderedComplex(0, 1)
    assert Validator({"min": 0, "max": 0}).validate(val) == val
