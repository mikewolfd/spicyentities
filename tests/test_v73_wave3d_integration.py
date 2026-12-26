"""Wave 3D (`seed-v73`) cross-track integration tests.

Verifies:
1. All 18 new ``seed-v73`` Wave 3 connectors (Streams 3A -> 3B -> 3C) are registered in
   ``SEED_V73_CONNECTOR_CLASSES``, ``get_seed_v73_connectors()``, ``get_full_stack_connectors()``,
   and ``release_runner.CONNECTOR_CLASS_REGISTRY`` with unique names and zero registration violations,
   while preserving backward compatibility for ``ALL_CONNECTOR_CLASSES`` (32 connectors).
2. Declarative ``release_runner`` path-template expansion and fail-closed symlink/type guards for
   ``ring2_export_dir`` (``regional_state_charters``), ``attribution_export_dir``
   (``cc_by_nc_sources``), and ``state_lobbying_40`` mirror reconciliation options.
3. Integrated Wave 3D-Witness ratification constants (``WITNESS_WAVE2C_RATIFICATION``,
   ``W2C_CENSUS_AUDIT_PIN``, 10 strata / 309 frame cap) and ``enclave_eval`` audit helpers.
4. Zero private developer host paths across all Wave 3 tracked source and test modules.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from spicyentities import enclave_eval, precision, rulings
from spicyentities.connector_engine import _canonicalize_config_value
from spicyentities.connector_spec import validate_connector_registration
from spicyentities.connectors import (
    ALL_CONNECTOR_CLASSES,
    SEED_V73_CONNECTOR_CLASSES,
    SEED_V73_CONNECTORS,
    CcByNcPublicConnector,
    RegionalStateChartersConnector,
    StateLobbying40Connector,
    get_full_stack_connectors,
    get_seed_v73_connectors,
)
from spicyentities.connectors.state_lobbying_40 import GovSpotReconciliationReceipt
from spicyentities.guards import WAVE2C_RATIFIED_WITNESS_STRATA
from spicyentities.release_runner import (
    CONNECTOR_CLASS_REGISTRY,
    ReleaseConfigError,
    instantiate_connectors,
    parse_release_config,
)

REPO_ROOT = Path(__file__).resolve().parents[1]

EXPECTED_SEED_V73_NAMES: tuple[str, ...] = (
    # Wave 3A (7)
    "fed_nic",
    "gleif_crosswalk",
    "nccs_dark_money",
    "fac_sam_sbir",
    "dol_form5500",
    "pcaob_form_ap",
    "fcc_bdc_ipeds",
    # Wave 3B (7)
    "faa_aircraft",
    "fcc_broadcast_323",
    "nrc_reactors",
    "gsa_faca",
    "dol_olms_persuaders",
    "ferc_561_fed_boards",
    "canada_lobbying",
    # Wave 3C (4)
    "enforcement_tracker",
    "state_lobbying_40",
    "regional_state_charters",
    "cc_by_nc_sources",
)


def _minimal_release_doc(connectors: list[dict[str, object]]) -> dict[str, object]:
    return {
        "release_id": "seed-v73-test",
        "as_of": "2026-12-25",
        "base_snapshot_dir": "base_snapshot",
        "output_dir": "out_snapshot",
        "connectors": connectors,
        "pinned_inputs": {},
    }


def test_seed_v73_registry_completeness_and_backward_compatibility() -> None:
    """All 18 Wave 3 connectors register cleanly while keeping ALL_CONNECTOR_CLASSES at 32."""
    assert len(ALL_CONNECTOR_CLASSES) == 32
    assert len(SEED_V73_CONNECTOR_CLASSES) == 18
    assert len(SEED_V73_CONNECTORS) == 18

    instances = get_seed_v73_connectors()
    names = tuple(c.name for c in instances)
    assert names == EXPECTED_SEED_V73_NAMES
    assert len(set(names)) == 18

    for conn in instances:
        assert validate_connector_registration(conn, allow_tier2_mint=True) == []
        assert conn.name in CONNECTOR_CLASS_REGISTRY
        assert CONNECTOR_CLASS_REGISTRY[conn.name] is type(conn)

    full_stack_names = [c.name for c in get_full_stack_connectors()]
    assert len(full_stack_names) == len(set(full_stack_names))
    for name in EXPECTED_SEED_V73_NAMES:
        assert name in full_stack_names
    assert full_stack_names[-1] == "cross-connector-reconcile"


def _sample_gov_receipt_doc(*, mirror_sha256: str = "a" * 64, status: str = "verified") -> dict[str, object]:
    return {
        "feed_key": "tx_mirror_csv",
        "mirror_sha256": mirror_sha256,
        "gov_source_url": "https://www.ethics.state.tx.us/data/lobby/",
        "checked_rows": 25,
        "matched_rows": 25,
        "mismatch_count": 0,
        "sample_locators": [f"tx-row-{i}" for i in range(1, 26)],
        "verified_at": "2026-12-25T18:00:00Z",
        "verifier": "blind-audit-v73",
        "status": status,
        "notes": "25/25 rows matched live TX Ethics Commission portal",
    }


def test_release_runner_instantiates_wave3_path_and_mirror_options(tmp_path: Path) -> None:
    """release_runner expands attribution_export_dir, ring2_export_dir, and parses mirror receipts into dataclasses."""
    receipt_file = tmp_path / "tx_gov_receipt.json"
    receipt_file.write_text(json.dumps(_sample_gov_receipt_doc()), encoding="utf-8")

    env = {"V73_WORK": str(tmp_path)}
    cfg = parse_release_config(
        _minimal_release_doc(
            [
                {"name": "fed_nic"},
                {"name": "faa_aircraft"},
                {"name": "canada_lobbying"},
                {
                    "name": "regional_state_charters",
                    "options": {
                        "linked_only_ring1": True,
                        "ring2_export_dir": "${V73_WORK}/ring2_regional",
                    },
                },
                {
                    "name": "cc_by_nc_sources",
                    "options": {
                        "attribution_export_dir": "${V73_WORK}/cc_attr",
                    },
                },
                {
                    "name": "state_lobbying_40",
                    "options": {
                        "mirror_pin_keys": ["tx_mirror_csv"],
                        "mirror_flags_by_sha256": {"a" * 64: True},
                        "mirror_reconciliation_receipts": {
                            "tx_mirror_csv": "${V73_WORK}/tx_gov_receipt.json"
                        },
                    },
                },
            ]
        )
    )
    insts = instantiate_connectors(cfg, base_dir=tmp_path, env=env)
    by_name = {c.name: c for c in insts}

    reg_conn = by_name["regional_state_charters"]
    assert isinstance(reg_conn, RegionalStateChartersConnector)
    assert reg_conn.linked_only_ring1 is True
    assert reg_conn.ring2_export_dir == tmp_path / "ring2_regional"

    cc_conn = by_name["cc_by_nc_sources"]
    assert isinstance(cc_conn, CcByNcPublicConnector)
    assert cc_conn.attribution_export_dir == tmp_path / "cc_attr"

    sl_conn = by_name["state_lobbying_40"]
    assert isinstance(sl_conn, StateLobbying40Connector)
    assert sl_conn.mirror_pin_keys == frozenset({"tx_mirror_csv"})
    assert sl_conn.mirror_flags_by_sha256 == {"a" * 64: True}
    rec = sl_conn.mirror_reconciliation_receipts["tx_mirror_csv"]
    assert isinstance(rec, GovSpotReconciliationReceipt)
    assert rec.mirror_sha256 == "a" * 64
    assert rec.checked_rows == 25

    # Modifying receipt content on disk MUST change canonicalized config (no stale phase_cache hits!).
    before_canon = _canonicalize_config_value(sl_conn, _seen=set())
    receipt_file.write_text(json.dumps(_sample_gov_receipt_doc(mirror_sha256="b" * 64)), encoding="utf-8")
    sl_conn_updated = instantiate_connectors(cfg, base_dir=tmp_path, env=env)[-1]
    after_canon = _canonicalize_config_value(sl_conn_updated, _seen=set())
    assert before_canon != after_canon


def test_release_runner_rejects_symlinks_and_bad_types_for_wave3_options(tmp_path: Path) -> None:
    """Fail closed on symlinks, missing receipts, contradictory ring2, and bad option types."""
    real_dir = tmp_path / "real_dir"
    real_dir.mkdir()
    sym_dir = tmp_path / "sym_dir"
    sym_dir.symlink_to(real_dir)

    real_file = tmp_path / "real_receipt.json"
    real_file.write_text("{}", encoding="utf-8")
    sym_file = tmp_path / "sym_receipt.json"
    sym_file.symlink_to(real_file)

    env = {"V73_WORK": str(tmp_path)}

    # 1. Symlink attribution_export_dir refused
    cfg_sym_attr = parse_release_config(
        _minimal_release_doc(
            [{"name": "cc_by_nc_sources", "options": {"attribution_export_dir": "${V73_WORK}/sym_dir"}}]
        )
    )
    with pytest.raises(ReleaseConfigError, match="symbolic link refused"):
        instantiate_connectors(cfg_sym_attr, base_dir=tmp_path, env=env)

    # 2. Non-string attribution_export_dir refused
    cfg_bad_attr = parse_release_config(
        _minimal_release_doc(
            [{"name": "cc_by_nc_sources", "options": {"attribution_export_dir": 123}}]
        )
    )
    with pytest.raises(ReleaseConfigError, match="attribution_export_dir must be a path string"):
        instantiate_connectors(cfg_bad_attr, base_dir=tmp_path, env=env)

    # 3. Contradictory regional_state_charters ring2_export_dir with linked_only_ring1=False refused
    cfg_contra = parse_release_config(
        _minimal_release_doc(
            [
                {
                    "name": "regional_state_charters",
                    "options": {
                        "linked_only_ring1": False,
                        "ring2_export_dir": "${V73_WORK}/r2",
                    },
                }
            ]
        )
    )
    with pytest.raises(ReleaseConfigError, match="ring2_export_dir requires linked_only_ring1=True"):
        instantiate_connectors(cfg_contra, base_dir=tmp_path, env=env)

    # 4. Symlink mirror_reconciliation_receipts file refused
    cfg_sym_rec = parse_release_config(
        _minimal_release_doc(
            [
                {
                    "name": "state_lobbying_40",
                    "options": {
                        "mirror_reconciliation_receipts": {
                            "tx": "${V73_WORK}/sym_receipt.json",
                        }
                    },
                }
            ]
        )
    )
    with pytest.raises(ReleaseConfigError, match="symbolic link refused"):
        instantiate_connectors(cfg_sym_rec, base_dir=tmp_path, env=env)

    # 5. Directory passed as mirror_reconciliation_receipts refused
    cfg_dir_rec = parse_release_config(
        _minimal_release_doc(
            [
                {
                    "name": "state_lobbying_40",
                    "options": {
                        "mirror_reconciliation_receipts": {
                            "tx": "${V73_WORK}/real_dir",
                        }
                    },
                }
            ]
        )
    )
    with pytest.raises(ReleaseConfigError, match="is not a regular file"):
        instantiate_connectors(cfg_dir_rec, base_dir=tmp_path, env=env)

    # 6. Non-bool in mirror_flags_by_sha256 refused
    cfg_bad_flag = parse_release_config(
        _minimal_release_doc(
            [
                {
                    "name": "state_lobbying_40",
                    "options": {"mirror_flags_by_sha256": {"a" * 64: "yes"}},
                }
            ]
        )
    )
    with pytest.raises(ReleaseConfigError, match="mirror_flags_by_sha256 must be a mapping"):
        instantiate_connectors(cfg_bad_flag, base_dir=tmp_path, env=env)

    # 7. Bare string passed as mirror_pin_keys refused
    cfg_bad_keys = parse_release_config(
        _minimal_release_doc(
            [
                {
                    "name": "state_lobbying_40",
                    "options": {"mirror_pin_keys": "tx_mirror"},
                }
            ]
        )
    )
    with pytest.raises(ReleaseConfigError, match="mirror_pin_keys must be a list"):
        instantiate_connectors(cfg_bad_keys, base_dir=tmp_path, env=env)

    # 8. Malformed receipt JSON (missing required fields) fails closed at instantiation time
    cfg_bad_rec_json = parse_release_config(
        _minimal_release_doc(
            [
                {
                    "name": "state_lobbying_40",
                    "options": {
                        "mirror_reconciliation_receipts": {"tx": "${V73_WORK}/real_receipt.json"}
                    },
                }
            ]
        )
    )
    with pytest.raises(ReleaseConfigError, match="requires string list 'sample_locators'"):
        instantiate_connectors(cfg_bad_rec_json, base_dir=tmp_path, env=env)


def test_wave3d_witness_ratification_and_enclave_symbols_integrated() -> None:
    """Wave 3D-Witness ratification constants and Wave 3C enclave audit helpers are wired together."""
    assert rulings.WITNESS_WAVE2C_RATIFICATION in rulings.AUDIENCE_RULINGS
    assert len(WAVE2C_RATIFIED_WITNESS_STRATA) == 10
    assert sum(cap for _, _, cap in WAVE2C_RATIFIED_WITNESS_STRATA) == 309
    w2c_entries = [
        e for e in precision.POST_ESTIMATE_AUDIT_REGISTRY if e.evidence_pin == precision.W2C_CENSUS_AUDIT_PIN
    ]
    assert len(w2c_entries) == 10
    assert callable(enclave_eval.audit_public_export_dir)


def test_zero_private_host_paths_in_wave3_v73_tracked_files() -> None:
    """Zero hardcoded developer home-directory prefixes in any Wave 3 v73 source or test file."""
    wave3_files = [
        # Wave 3A
        "src/spicyentities/connectors/_wave3a_zip.py",
        "src/spicyentities/connectors/fed_nic.py",
        "src/spicyentities/connectors/gleif_crosswalk.py",
        "src/spicyentities/connectors/nccs_dark_money.py",
        "src/spicyentities/connectors/fac_sam_sbir.py",
        "src/spicyentities/connectors/dol_form5500.py",
        "src/spicyentities/connectors/pcaob_form_ap.py",
        "src/spicyentities/connectors/fcc_bdc_ipeds.py",
        "src/spicyentities/connectors/epa_tri.py",
        # Wave 3B
        "src/spicyentities/connectors/_wave3b_zip.py",
        "src/spicyentities/connectors/faa_aircraft.py",
        "src/spicyentities/connectors/fcc_broadcast_323.py",
        "src/spicyentities/connectors/nrc_reactors.py",
        "src/spicyentities/connectors/gsa_faca.py",
        "src/spicyentities/connectors/dol_olms_persuaders.py",
        "src/spicyentities/connectors/ferc_561_fed_boards.py",
        "src/spicyentities/connectors/canada_lobbying.py",
        # Wave 3C
        "src/spicyentities/connectors/_wave3c_archives.py",
        "src/spicyentities/connectors/enforcement_tracker.py",
        "src/spicyentities/connectors/state_lobbying_40.py",
        "src/spicyentities/connectors/il_ia_la_ri_charters.py",
        "src/spicyentities/connectors/cc_by_nc_sources.py",
        "src/spicyentities/enclave_eval.py",
        # Wave 3D-Witness
        "src/spicyentities/person_corroboration.py",
        "src/spicyentities/guards.py",
        "src/spicyentities/precision.py",
        "src/spicyentities/rulings.py",
        "src/spicyentities/connectors/__init__.py",
        # Tests
        "tests/test_wave3a_tier0_bridges.py",
        "tests/test_connector_epa_tri.py",
        "tests/test_wave3b_chrome_assets.py",
        "tests/test_wave3b_revolving_door.py",
        "tests/test_wave3b_canada_lobbying.py",
        "tests/test_wave3c_enforcement_and_lobbying.py",
        "tests/test_wave3c_regional_charters_and_ccbync.py",
        "tests/test_wave3c_enclave_eval.py",
        "tests/test_v73_wave3d_integration.py",
    ]
    forbidden = ("/" + "Users/", "/" + "home/", "C:\\" + "Users\\")
    hits: list[str] = []
    for rel in wave3_files:
        text = (REPO_ROOT / rel).read_text(encoding="utf-8")
        for needle in forbidden:
            if needle in text:
                hits.append(f"{rel}: contains {needle!r}")
    assert hits == []
