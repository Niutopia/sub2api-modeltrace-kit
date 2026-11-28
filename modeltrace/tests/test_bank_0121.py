"""0.1.21: fingerprint bank synced from Hanmo123/ModelTrace (fork of xqy2006/ModelTrace)."""
import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from modeltrace.config import ConfigError
from modeltrace.fingerprint import analyze_global_outputs, load_bank
from tests.test_per_account_d2 import MockHostClient, MockProbeTransport, make_service

ROOT = Path(__file__).resolve().parents[1]
BANK = ROOT / "modeltrace" / "data" / "unified_bank.json"  # the file the service loads


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_provenance_hashes_match_copied_upstream_files():
    provenance = json.loads((ROOT / "PROVENANCE.json").read_text(encoding="utf-8"))
    assert provenance["upstream"]["repository"] == "https://github.com/Hanmo123/ModelTrace"
    for item in provenance["copied_unmodified"]:
        assert _sha256(ROOT / item["service_path"]) == item["sha256"], item["service_path"]


def test_bank_has_the_new_models_with_consistent_vectors():
    bank = load_bank(BANK)
    ids = [model["id"] for model in bank["models"]]
    assert len(ids) == len(set(ids)) == 37
    assert ids == bank["robust"]["model_order"]
    for model in ("gpt-6-astra", "gpt-6.1-sol", "gpt-6.1-terra", "gpt-6.2-sol", "gpt-6.2-astra"):
        assert model in ids
    assert {m["id"] for m in bank["models"] if m.get("unreleased")} == {"gpt-6.2-sol", "gpt-6.2-astra"}
    for key in ("1", "2", "3"):
        assert bank["calibration"][key]["beta"] > 0


def test_unreleased_flag_is_reported_per_model():
    bank = load_bank(BANK)
    numbers = ", ".join(str(1 + (i * 37) % 355) for i in range(300))
    analysis = analyze_global_outputs([{"text": numbers, "expected_count": 300}], bank)
    flagged = {item["model"] for item in analysis["results"] if item.get("unreleased")}
    assert flagged == {"gpt-6.2-sol", "gpt-6.2-astra"}


def test_old_production_alias_for_gpt_61_sol_is_rejected_now(tmp_path, fake_clock):
    # Until 0.1.20 production mapped gpt-6.1-sol -> gpt-6-astra because the bank had no
    # gpt-6.1-sol. The alias would now shadow a real bank model; the deploy must drop it.
    host = MockHostClient([])
    with patch("modeltrace.service.HostClient", return_value=host), pytest.raises(ConfigError):
        make_service(tmp_path, fake_clock, host_client=host, transport=MockProbeTransport(),
                     config_overrides={"model_aliases": {"gpt-6.1-sol": "gpt-6-astra"}})
