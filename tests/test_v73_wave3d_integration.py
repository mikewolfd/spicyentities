"""Wave 3D (`seed-v73`) cross-track integration tests.

Verifies:
1. All 18 new ``seed-v73`` Wave 3 connectors (Streams 3A -> 3B -> 3C) are registered in
   ``SEED_V73_CONNECTOR_CLASSES``, ``get_seed_v73_connectors()``, ``get_full_stack_connectors()``,
   and ``release_runner.CONNECTOR_CLASS_REGISTRY`` with unique names and zero registration violations,
   while preserving backward compatibility for ``ALL_CONNECTOR_CLASSES`` (32 connectors) and
   scheduling Wave 3A Tier-0 bridges in Phase 0 ahead of Wave 3B/3C cross-linkers in Phase 1.
2. Declarative ``release_runner`` path-template expansion, remote-URI/host-path/symlink refusal,
   strict hex64 & non-null checks, and shared ``validate_spot_reconciliation_receipt`` enforcement
   for ``regional_state_charters``, ``cc_by_nc_sources``, ``state_lobbying_40``, and ``epa_tri``.
3. End-to-end ``release_runner`` instantiation -> ``run_connectors()`` + ``phase_cache_dir``
   execution across ``StateLobbying40Connector`` and ``CcByNcPublicConnector``.
4. Integrated Wave 3D-Witness ratification constants (``WITNESS_WAVE2C_RATIFICATION``,
   ``W2C_CENSUS_AUDIT_PIN``, 10 strata / 309 frame cap) and ``enclave_eval`` audit helpers.
5. Zero private developer host paths across all Wave 3 tracked source and test modules.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import pytest

from spicyentities import enclave_eval, precision, rulings
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.connector_engine import (
    EngineOptions,
    _canonicalize_config_value,
    connector_phase,
    partition_connector_phases,
    run_connectors,
)
from spicyentities.connector_spec import ConnectorInputPin, validate_connector_registration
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
from spicyentities.connectors.state_lobbying_40 import (
    MAX_SPOT_RECONCILIATION_RECEIPT_BYTES,
    GovSpotReconciliationReceipt,
    ThirdPartyMirrorRefusedError,
    validate_spot_reconciliation_receipt,
)
from spicyentities.guards import WAVE2C_RATIFIED_WITNESS_STRATA
from spicyentities.release_runner import (
    CONNECTOR_CLASS_REGISTRY,
    ReleaseConfigError,
    instantiate_connectors,
    parse_release_config,
)
from tests.test_connector_gleif_rr import _OfflineDdkBackend

REPO_ROOT = Path(__file__).resolve().parents[1]

EXPECTED_WAVE3A_NAMES: tuple[str, ...] = (
    "fed_nic",
    "gleif_crosswalk",
    "nccs_dark_money",
    "fac_sam_sbir",
    "dol_form5500",
    "pcaob_form_ap",
    "fcc_bdc_ipeds",
)
EXPECTED_WAVE3B_NAMES: tuple[str, ...] = (
    "faa_aircraft",
    "fcc_broadcast_323",
    "nrc_reactors",
    "gsa_faca",
    "dol_olms_persuaders",
    "ferc_561_fed_boards",
    "canada_lobbying",
)
EXPECTED_WAVE3C_NAMES: tuple[str, ...] = (
    "enforcement_tracker",
    "state_lobbying_40",
    "regional_state_charters",
    "cc_by_nc_sources",
)
EXPECTED_SEED_V73_NAMES: tuple[str, ...] = (
    *EXPECTED_WAVE3A_NAMES,
    *EXPECTED_WAVE3B_NAMES,
    *EXPECTED_WAVE3C_NAMES,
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


def _sample_gov_receipt_doc(
    *,
    feed_key: str = "tx_mirror_csv",
    mirror_sha256: str = "a" * 64,
    status: str = "verified",
    gov_source_url: str = "https://www.ethics.state.tx.us/data/lobby/",
    checked_rows: object = 25,
    matched_rows: object = 25,
    mismatch_count: object = 0,
    sample_locators: list[str] | None = None,
    verified_at: str = "2026-12-25T18:00:00Z",
    verifier: str = "blind-audit-v73",
) -> dict[str, object]:
    return {
        "feed_key": feed_key,
        "mirror_sha256": mirror_sha256,
        "gov_source_url": gov_source_url,
        "checked_rows": checked_rows,
        "matched_rows": matched_rows,
        "mismatch_count": mismatch_count,
        "sample_locators": sample_locators
        if sample_locators is not None
        else [f"tx-row-{i}" for i in range(1, 26)],
        "verified_at": verified_at,
        "verifier": verifier,
        "status": status,
        "notes": "25/25 rows matched live TX Ethics Commission portal",
    }


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_seed_v73_registry_completeness_and_two_phase_ordering() -> None:
    """All 18 Wave 3 connectors register cleanly, preserve ALL=32, and schedule Wave 3A before 3B/3C."""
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

    # Wave 3A Tier-0 spine bridges run in Phase 0; Wave 3B/3C downstream consumers run in Phase 1.
    for name in EXPECTED_WAVE3A_NAMES:
        assert connector_phase(name) == 0
    for name in (*EXPECTED_WAVE3B_NAMES, *EXPECTED_WAVE3C_NAMES):
        assert connector_phase(name) == 1

    full_stack = get_full_stack_connectors()
    full_stack_names = [c.name for c in full_stack]
    assert len(full_stack_names) == len(set(full_stack_names))
    for name in EXPECTED_SEED_V73_NAMES:
        assert name in full_stack_names
    assert full_stack_names[-1] == "cross-connector-reconcile"

    buckets = partition_connector_phases(full_stack, two_phase=True)
    phase_by_name = {c.name: phase for phase, conns in buckets for c in conns}
    for name in EXPECTED_WAVE3A_NAMES:
        assert phase_by_name[name] == (0, 0)
    for name in (*EXPECTED_WAVE3B_NAMES, *EXPECTED_WAVE3C_NAMES):
        assert phase_by_name[name] == (1, 0)
    assert phase_by_name["cross-connector-reconcile"] == (2, 0)


def test_release_runner_instantiates_wave3_path_and_mirror_options(tmp_path: Path) -> None:
    """release_runner expands attribution_export_dir, ring2_export_dir, and verified mirror receipts."""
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


def test_release_runner_enforces_security_boundaries_and_receipt_validation(tmp_path: Path) -> None:
    """Fail closed on symlinks, remote URIs, null options, non-hex64 flags, and forged receipts."""
    real_dir = tmp_path / "real_dir"
    real_dir.mkdir()
    sym_dir = tmp_path / "sym_dir"
    sym_dir.symlink_to(real_dir)

    real_file = tmp_path / "real_receipt.json"
    real_file.write_text("{}", encoding="utf-8")
    sym_file = tmp_path / "sym_receipt.json"
    sym_file.symlink_to(real_file)

    env = {"V73_WORK": str(tmp_path), "REMOTE_URL": "s3://evil-bucket/prefix"}

    # 1. Symlink / non-string / remote URI / host-path refusal on BOTH ring2_export_dir & attribution_export_dir
    for conn_name, opt_name, extra in (
        ("cc_by_nc_sources", "attribution_export_dir", {}),
        ("regional_state_charters", "ring2_export_dir", {"linked_only_ring1": True}),
    ):
        cfg_sym = parse_release_config(
            _minimal_release_doc([{"name": conn_name, "options": {**extra, opt_name: "${V73_WORK}/sym_dir"}}])
        )
        with pytest.raises(ReleaseConfigError, match="symbolic link refused"):
            instantiate_connectors(cfg_sym, base_dir=tmp_path, env=env)

        cfg_non_str = parse_release_config(
            _minimal_release_doc([{"name": conn_name, "options": {**extra, opt_name: 123}}])
        )
        with pytest.raises(ReleaseConfigError, match=f"{opt_name} must be a path string"):
            instantiate_connectors(cfg_non_str, base_dir=tmp_path, env=env)

        for uri_val in ("s3://evil-bucket/out", "https://evil.example/out", "${REMOTE_URL}/out"):
            cfg_uri = parse_release_config(
                _minimal_release_doc([{"name": conn_name, "options": {**extra, opt_name: uri_val}}])
            )
            with pytest.raises(ReleaseConfigError, match="remote URI schemes are forbidden"):
                instantiate_connectors(cfg_uri, base_dir=tmp_path, env=env)

        with pytest.raises(ReleaseConfigError, match="hardcoded host path"):
            parse_release_config(
                _minimal_release_doc(
                    [{"name": conn_name, "options": {**extra, opt_name: "/" + "Users/dev/leak"}}]
                )
            )

    # 2. Connectors that do not accept ring2_export_dir / attribution_export_dir fail closed
    for opt_name in ("ring2_export_dir", "attribution_export_dir"):
        cfg_unsupported = parse_release_config(
            _minimal_release_doc([{"name": "fed_nic", "options": {opt_name: "${V73_WORK}/unused"}}])
        )
        with pytest.raises(ReleaseConfigError, match="Failed to instantiate connector 'fed_nic'"):
            instantiate_connectors(cfg_unsupported, base_dir=tmp_path, env=env)

    # 3. Contradictory regional_state_charters ring2_export_dir with linked_only_ring1=False refused
    cfg_contra = parse_release_config(
        _minimal_release_doc(
            [
                {
                    "name": "regional_state_charters",
                    "options": {"linked_only_ring1": False, "ring2_export_dir": "${V73_WORK}/r2"},
                }
            ]
        )
    )
    with pytest.raises(ReleaseConfigError, match="ring2_export_dir requires linked_only_ring1=True"):
        instantiate_connectors(cfg_contra, base_dir=tmp_path, env=env)

    # 4. Explicit JSON null (None) on non-nullable state_lobbying_40 options fails closed
    for opt_name in ("mirror_pin_keys", "mirror_flags_by_sha256", "mirror_reconciliation_receipts"):
        cfg_null = parse_release_config(
            _minimal_release_doc([{"name": "state_lobbying_40", "options": {opt_name: None}}])
        )
        with pytest.raises(ReleaseConfigError, match=opt_name):
            instantiate_connectors(cfg_null, base_dir=tmp_path, env=env)

    # 5. Non-hex64 / uppercase hex / non-bool mirror_flags_by_sha256 refused in BOTH runner & dataclass
    for bad_flags in ({"NOT_HEX64": True}, {"A" * 64: True}, {"a" * 64: "yes"}):
        cfg_bad_flag = parse_release_config(
            _minimal_release_doc(
                [{"name": "state_lobbying_40", "options": {"mirror_flags_by_sha256": bad_flags}}]
            )
        )
        with pytest.raises(ReleaseConfigError, match="mirror_flags_by_sha256"):
            instantiate_connectors(cfg_bad_flag, base_dir=tmp_path, env=env)
        with pytest.raises(ValueError, match="mirror_flags_by_sha256"):
            StateLobbying40Connector(mirror_flags_by_sha256=bad_flags)  # type: ignore[arg-type]

    # 6. Bare string passed as mirror_pin_keys refused
    cfg_bad_keys = parse_release_config(
        _minimal_release_doc([{"name": "state_lobbying_40", "options": {"mirror_pin_keys": "tx_mirror"}}])
    )
    with pytest.raises(ReleaseConfigError, match="mirror_pin_keys must be a list"):
        instantiate_connectors(cfg_bad_keys, base_dir=tmp_path, env=env)

    # 7. Symlink & directory mirror_reconciliation_receipts refused
    cfg_sym_rec = parse_release_config(
        _minimal_release_doc(
            [{"name": "state_lobbying_40", "options": {"mirror_reconciliation_receipts": {"tx": "${V73_WORK}/sym_receipt.json"}}}]
        )
    )
    with pytest.raises(ReleaseConfigError, match="symbolic link refused"):
        instantiate_connectors(cfg_sym_rec, base_dir=tmp_path, env=env)

    cfg_dir_rec = parse_release_config(
        _minimal_release_doc(
            [{"name": "state_lobbying_40", "options": {"mirror_reconciliation_receipts": {"tx": "${V73_WORK}/real_dir"}}}]
        )
    )
    with pytest.raises(ReleaseConfigError, match="is not a regular file"):
        instantiate_connectors(cfg_dir_rec, base_dir=tmp_path, env=env)

    # 8. Shared receipt semantic validation at validate-config/instantiation time (whitespace/control-char bypasses, status, URL, bools, key mismatch, size cap)
    for idx, (rkey, doc, err_match) in enumerate(
        [
            ("tx_mirror_csv", {}, "sample_locators"),
            (
                "tx_mirror_csv",
                _sample_gov_receipt_doc(sample_locators=["row" + " " * (i + 1) + "1" for i in range(25)]),
                "only 1 distinct sample_locators",
            ),
            (
                "tx_mirror_csv",
                _sample_gov_receipt_doc(sample_locators=["\x01" * (i + 1) for i in range(25)]),
                "only 0 distinct sample_locators",
            ),
            ("tx_mirror_csv", _sample_gov_receipt_doc(status="rejected"), "status='rejected'"),
            ("tx_mirror_csv", _sample_gov_receipt_doc(gov_source_url="http://evil.example.com/"), "official https"),
            ("tx_mirror_csv", _sample_gov_receipt_doc(checked_rows=True), "checked_rows"),
            ("tx_mirror_csv", _sample_gov_receipt_doc(mirror_sha256="NOT_A_SHA256"), "64-hex SHA-256"),
            ("wrong_key", _sample_gov_receipt_doc(feed_key="tx_mirror_csv"), "key must match receipt"),
        ]
    ):
        rcpt = tmp_path / f"bad_receipt_{idx}.json"
        rcpt.write_text(json.dumps(doc), encoding="utf-8")
        cfg_bad = parse_release_config(
            _minimal_release_doc(
                [{"name": "state_lobbying_40", "options": {"mirror_reconciliation_receipts": {rkey: f"${{V73_WORK}}/{rcpt.name}"}}}]
            )
        )
        with pytest.raises(ReleaseConfigError, match=err_match):
            instantiate_connectors(cfg_bad, base_dir=tmp_path, env=env)

    # Direct dataclass bypass with whitespace/control-char locators MUST ALSO be refused by validate_spot_reconciliation_receipt!
    forged_dc = GovSpotReconciliationReceipt(
        feed_key="tx_mirror_csv",
        mirror_sha256="a" * 64,
        gov_source_url="https://www.ethics.state.tx.us/data/lobby/",
        checked_rows=25,
        matched_rows=25,
        mismatch_count=0,
        sample_locators=tuple("row" + " " * (i + 1) + "1" for i in range(25)),
        verified_at="2026-12-25T18:00:00Z",
        verifier="attacker",
        status="verified",
    )
    with pytest.raises(ThirdPartyMirrorRefusedError, match="only 1 distinct sample_locators"):
        validate_spot_reconciliation_receipt(forged_dc, expected_mirror_sha256="a" * 64, feed_key="tx_mirror_csv")

    # Oversized receipt (> 1 MiB) fails closed
    huge_rcpt = tmp_path / "huge_receipt.json"
    huge_rcpt.write_bytes(b" " * (MAX_SPOT_RECONCILIATION_RECEIPT_BYTES + 16))
    with pytest.raises(ThirdPartyMirrorRefusedError, match="exceeds"):
        validate_spot_reconciliation_receipt(huge_rcpt)

    # Missing epa_tri auxiliary file raises ReleaseConfigError (never raw FileNotFoundError)
    cfg_epa_missing = parse_release_config(
        _minimal_release_doc(
            [{"name": "epa_tri", "options": {"ghgp_parent_path": "${V73_WORK}/does_not_exist.xlsb"}}]
        )
    )
    with pytest.raises(ReleaseConfigError, match="required path does not exist"):
        instantiate_connectors(cfg_epa_missing, base_dir=tmp_path, env=env)


def test_release_runner_to_run_connectors_wave3c_roundtrip_with_phase_cache(tmp_path: Path) -> None:
    """release_runner-instantiated StateLobbying40 & CcByNc connectors execute cleanly through run_connectors() + phase_cache_dir."""
    env_dir = tmp_path / "env"
    project = write_catalog_declarations(env_dir / "datamap")
    ledger_tail = write_fixture_ledger(env_dir / "ledger")
    fake_docspec = env_dir / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)

    seed = build_seed_release(
        env_dir / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = env_dir / "base_snap"
    manifest = freeze_base_snapshot(
        catalog_dir=seed.catalog_dir,
        data_dir=seed.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base_snap = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Minimal mirrored TX lobbying CSV + verified 25-row .gov receipt
    tx_csv = tmp_path / "tx_lobby_mirror.csv"
    tx_csv.write_text(
        "state,lobbyist_name,firm_name,client_name,filing_year\n"
        "TX,JANE SMITH,CAPITOL ADVOCATES LLC,ACME ENERGY CORP,2025\n",
        encoding="utf-8",
    )
    tx_sha = _sha256_file(tx_csv)
    tx_rcpt = tmp_path / "tx_mirror_receipt.json"
    tx_rcpt.write_text(
        json.dumps(_sample_gov_receipt_doc(feed_key="state_lobbying:tx", mirror_sha256=tx_sha)),
        encoding="utf-8",
    )

    # Minimal CC-BY-NC OpenSanctions org CSV
    os_csv = tmp_path / "opensanctions_targets.simple.csv"
    os_csv.write_text(
        "id,schema,name,aliases,birth_date,countries,addresses,identifiers,sanctions,phones,emails,dataset,first_seen,last_seen,last_change\n"
        "NK-TEST-1,Company,GLOBAL WIDGET HOLDINGS LTD,,1970-01-01,us,,5493001KJTIIGC8Y1R12,OFAC SDN,+1-555-0100,ops@example.com,us_ofac_sdn,2025-01-01,2025-12-01,2025-12-01\n",
        encoding="utf-8",
    )
    os_sha = _sha256_file(os_csv)

    env = {"V73_WORK": str(tmp_path)}
    cfg = parse_release_config(
        _minimal_release_doc(
            [
                {
                    "name": "state_lobbying_40",
                    "options": {
                        "mirror_pin_keys": ["state_lobbying:tx"],
                        "mirror_flags_by_sha256": {tx_sha: True},
                        "mirror_reconciliation_receipts": {
                            "state_lobbying:tx": "${V73_WORK}/tx_mirror_receipt.json"
                        },
                    },
                },
                {
                    "name": "cc_by_nc_sources",
                    "options": {
                        "attribution_export_dir": "${V73_WORK}/cc_attr_out",
                    },
                },
            ]
        )
    )
    connectors = instantiate_connectors(cfg, base_dir=tmp_path, env=env)
    per_connector_pins = {
        "state_lobbying_40": {
            "state_lobbying:tx": ConnectorInputPin(
                system="state_lobbying_client",
                provenance="retained",
                path=tx_csv,
                sha256=tx_sha,
                observed_at="2026-12-25T00:00:00Z",
                scope="state_lobbying:tx",
            )
        },
        "cc_by_nc_sources": {
            "opensanctions_targets": ConnectorInputPin(
                system="lei",
                provenance="retained",
                path=os_csv,
                sha256=os_sha,
                observed_at="2026-12-25T00:00:00Z",
                scope="cc_by_nc:opensanctions",
            )
        },
    }

    cache_dir = tmp_path / "phase_cache"
    opts = EngineOptions(
        as_of=date(2026, 12, 25),
        allow_tier2_mint=True,
        two_phase=True,
    )
    res_cold = run_connectors(
        base_snap,
        connectors,
        output_dir=tmp_path / "out_cold",
        ledger=ledger_tail,
        options=opts,
        connector_input_pins=per_connector_pins,
        phase_cache_dir=cache_dir,
    )
    attr_file = tmp_path / "cc_attr_out" / "cc_by_nc_attribution.json"
    assert attr_file.is_file()
    assert res_cold.phase_cache_events
    assert all(ev["status"] == "miss" for ev in res_cold.phase_cache_events)

    # Warm re-run verifies cached output AND external attribution sidecar without re-extracting.
    res_warm = run_connectors(
        base_snap,
        connectors,
        output_dir=tmp_path / "out_warm",
        ledger=ledger_tail,
        options=opts,
        connector_input_pins=per_connector_pins,
        phase_cache_dir=cache_dir,
    )
    assert res_warm.phase_cache_events
    assert all(ev["status"] == "hit" for ev in res_warm.phase_cache_events)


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
    """Zero hardcoded developer home-directory prefixes across all 41 Wave 3 v73 modified files."""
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
        # Wave 3D-Witness & Wave 3D Integration
        "datamap/answers/answers.odcs.json",
        "src/spicyentities/person_corroboration.py",
        "src/spicyentities/guards.py",
        "src/spicyentities/precision.py",
        "src/spicyentities/rulings.py",
        "src/spicyentities/connectors/__init__.py",
        "src/spicyentities/connector_engine.py",
        "src/spicyentities/release_runner.py",
        # Tests
        "tests/test_wave3a_tier0_bridges.py",
        "tests/test_connector_epa_tri.py",
        "tests/test_wave3b_chrome_assets.py",
        "tests/test_wave3b_revolving_door.py",
        "tests/test_wave3b_canada_lobbying.py",
        "tests/test_wave3c_enforcement_and_lobbying.py",
        "tests/test_wave3c_regional_charters_and_ccbync.py",
        "tests/test_wave3c_enclave_eval.py",
        "tests/test_ledger_and_guards.py",
        "tests/test_person_corroboration.py",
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
