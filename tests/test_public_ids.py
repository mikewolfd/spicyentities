import pytest

from spicyentities.public_ids import entity_id_from_url, public_url


@pytest.mark.parametrize("kind", ["person", "org", "gov_unit"])
def test_public_link_round_trip(kind):
    value = f"{kind}:494019d4083c3e30"
    url = f"https://id.spicygov.ai/{kind}/494019d4083c3e30"
    assert public_url(value) == url
    assert entity_id_from_url(url) == value


@pytest.mark.parametrize("link", [
    "http://id.spicygov.ai/person/494019d4083c3e30",
    "https://id.spicygov.ai.example/person/494019d4083c3e30",
    "https://id.spicygov.ai/person:494019d4083c3e30",
    "https://id.spicygov.ai/person/494019d4083c3e30?redirect",
    "https://id.spicygov.ai/person/494019d4083c3e30#org",
    "https://id.spicygov.ai/agency/494019d4083c3e30",
    "https://id.spicygov.ai/org/ABC",
    "urn:rkaf:person:494019d4083c3e30",
])
def test_refuse_other_namespaces_and_noncanonical_links(link):
    with pytest.raises(ValueError):
        entity_id_from_url(link)
