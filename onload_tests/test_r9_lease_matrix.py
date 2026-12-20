import os
from unittest.mock import patch

import pytest

from hisparse_onload.sparse_reads import ReadPolicy
from .r9_lease_matrix import PROFILES, plan, settings
from .residency_matrix import TUNABLE


@pytest.mark.parametrize("profile", PROFILES)
def test_paired_profiles(profile):
    for tail in (0, 8 << 20):
        policies, owner = settings(profile, tail=tail)
        for case in ("smoke", "origin"):
            plan(case=case, policies=policies, workload={"decode_writeback": bool(tail)})
        assert policies["ds-local"] == policies["staged"]
        env = policies["required"]["env"]
        assert bool(env["HISPARSE_REQUIRE_OWNER_LEASES"]) == bool(owner["service"]["source_lease_bytes"])
        assert all(key in TUNABLE and str(env[key]) == value for key, value in owner["env"].items())
        with patch.dict(os.environ, owner["env"], clear=True):
            assert ReadPolicy.from_env().mode == profile.split("-")[0]


@pytest.mark.parametrize("kwargs", [{"width": 0}, {"reserve": -1}, {"budget": 0}, {"tail": -64}])
def test_invalid_budget(kwargs):
    with pytest.raises(ValueError):
        settings("page-lease", **kwargs)


def test_priming_is_separate_from_service_configuration():
    original, baseline = settings("exact-owner")
    assert baseline["prime"] is False
    for profile in ("exact-handles", "exact-primed"):
        policies, owner = settings(profile)
        assert policies["required"]["env"].pop("HISPARSE_REQUIRE_OWNER_HANDLES") == 1
        assert policies == original
        assert owner == dict(baseline, prime=profile == "exact-primed")
        assert owner["service"]["source_lease_bytes"] > 0
        assert owner["service"]["admission_hits"] == 1
        assert "prime" not in owner["service"]
