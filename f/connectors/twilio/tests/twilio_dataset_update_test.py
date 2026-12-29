import json
import sys
import types

import pytest

from f.connectors.twilio.twilio_dataset_update import (
    apply_filter_value,
    build_dataset_update_message,
    main,
)

_TEMPLATE = {
    "account_sid": "AC",
    "auth_token": "token",
    "origin_number": "+10000000000",
    "recipients": ["+20000000000"],
    "content_sid": "HX",
    "messaging_service_sid": "MG",
}

_COMAPEO_MESSAGE = (
    "20 new CoMapeo observations were written to *comapeo_my_data*. "
    "Categories: animals, historical places, trees. "
    "View them here: https://explorer.springfield.guardianconnector.net/map/comapeo_my_data"
)


def _install_twilio(monkeypatch):
    sent = []

    class Messages:
        def create(self, **kwargs):
            sent.append(kwargs)

    class Client:
        def __init__(self, account_sid, auth_token):
            self.messages = Messages()

    twilio_rest = types.ModuleType("twilio.rest")
    twilio_rest.Client = Client
    twilio = types.ModuleType("twilio")
    twilio.rest = twilio_rest
    monkeypatch.setitem(sys.modules, "twilio", twilio)
    monkeypatch.setitem(sys.modules, "twilio.rest", twilio_rest)
    return sent


def test_comapeo_observations_message(monkeypatch):
    sent = _install_twilio(monkeypatch)

    message = main(
        data_statistics={
            "new_records": 20,
            "data_type": "CoMapeo observations",
            "filter_column": "categories",
            "list_of_values": ["animals", "historical places", "trees"],
        },
        instance_slug="springfield",
        db_table_name="comapeo_my_data",
        twilio_message_template=_TEMPLATE,
    )

    assert message == _COMAPEO_MESSAGE
    assert json.loads(sent[0]["content_variables"])["1"] == _COMAPEO_MESSAGE


@pytest.mark.parametrize(
    ("statistics", "instance_slug", "bbox", "expected"),
    [
        (
            {"new_records": 5},
            None,
            None,
            "5 new records were written to *table_a*.",
        ),
        (
            {"new_records": 5, "filter_column": "categories"},
            "springfield",
            None,
            "5 new records were written to *table_a*. "
            "View them here: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            {"new_records": 5, "list_of_values": ["roads"]},
            None,
            None,
            "5 new records were written to *table_a*.",
        ),
        (
            {"new_records": 4, "data_type": "features"},
            "springfield",
            [[-61.8, 17.3], [-61.5, 17.6]],
            "4 new features were detected within an area of interest of "
            "[[-61.8, 17.3], [-61.5, 17.6]] and written to *table_a*. "
            "View them here: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            {
                "new_records": 4,
                "data_type": "features",
                "filter_column": "kind",
                "list_of_values": "roads",
            },
            None,
            "[[-61.8, 17.3], [-61.5, 17.6]]",
            "4 new features were detected within an area of interest of "
            "[[-61.8, 17.3], [-61.5, 17.6]] and written to *table_a*. Kind: roads.",
        ),
    ],
)
def test_optional_clauses(statistics, instance_slug, bbox, expected):
    assert (
        build_dataset_update_message(statistics, "table_a", instance_slug, bbox)
        == expected
    )


def test_zero_new_records_skips_send(monkeypatch):
    sent = _install_twilio(monkeypatch)

    message = main(
        data_statistics={"new_records": 0, "data_type": "features"},
        db_table_name="gov_parcels",
        twilio_message_template=_TEMPLATE,
        bbox=[[-61.8, 17.3], [-61.5, 17.6]],
    )

    assert message is None
    assert sent == []


def test_missing_new_records_raises():
    with pytest.raises(ValueError, match="new_records"):
        build_dataset_update_message({}, "table_a")


@pytest.mark.parametrize(
    ("language", "expected"),
    [
        ("English", "5 new records were written to *table_a*."),
        ("Español", "5 registros nuevos fueron escritos en *table_a*."),
        ("Português", "5 registros novos foram escritos em *table_a*."),
        ("Nederlands", "5 nieuwe registraties zijn weggeschreven naar *table_a*."),
        ("Swahili", "5 rekodi mpya zimeandikwa kwenye *table_a*."),
        ("Thai", "5 รายการ ใหม่ถูกเขียนลงใน *table_a*."),
    ],
)
def test_language_translates_fixed_wording(language, expected):
    assert (
        build_dataset_update_message({"new_records": 5}, "table_a", language=language)
        == expected
    )


def test_language_translates_area_and_link():
    message = build_dataset_update_message(
        {"new_records": 4, "data_type": "features"},
        "gov_parcels",
        instance_slug="springfield",
        bbox=[[-61.8, 17.3], [-61.5, 17.6]],
        language="Español",
    )
    assert message == (
        "4 elementos nuevos fueron detectados dentro de un área de interés de "
        "[[-61.8, 17.3], [-61.5, 17.6]] y escritos en *gov_parcels*. "
        "Consúltalos aquí: https://explorer.springfield.guardianconnector.net/map/gov_parcels"
    )


def test_unknown_language_raises():
    with pytest.raises(ValueError, match="language must be one of"):
        build_dataset_update_message({"new_records": 1}, "table_a", language="French")


_CATEGORY_COUNTS = {
    "new_records": 4,
    "data_type": "CoMapeo observations",
    "filter_column": "category",
    "list_of_values": {"Camp": 3, "Water Source": 1},
}


def test_counts_by_value_list_the_values():
    assert build_dataset_update_message(_CATEGORY_COUNTS, "table_a") == (
        "4 new CoMapeo observations were written to *table_a*. "
        "Categories: Camp, Water Source."
    )


@pytest.mark.parametrize("filter_value", ["Camp", " camp "])
def test_filter_value_reports_only_that_value(monkeypatch, filter_value):
    sent = _install_twilio(monkeypatch)

    message = main(
        data_statistics=_CATEGORY_COUNTS,
        db_table_name="table_a",
        twilio_message_template=_TEMPLATE,
        filter_value=filter_value,
    )

    assert message == (
        "3 new CoMapeo observations were written to *table_a*. Category: Camp."
    )
    assert len(sent) == 1


def test_filter_value_without_new_records_skips_send(monkeypatch):
    sent = _install_twilio(monkeypatch)

    message = main(
        data_statistics=_CATEGORY_COUNTS,
        db_table_name="table_a",
        twilio_message_template=_TEMPLATE,
        filter_value="Threat",
    )

    assert message is None
    assert sent == []


def test_filter_value_needs_counts():
    with pytest.raises(TypeError, match="filter_value"):
        apply_filter_value({"new_records": 2, "list_of_values": ["Camp"]}, "Camp")


@pytest.mark.parametrize(
    ("language", "expected"),
    [
        (
            "English",
            "2 new observations were written to *table_a*. Categories: Camp, Río. "
            "View them here: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Español",
            "2 observaciones nuevas fueron escritas en *table_a*. "
            "Categorías: Camp, Río. "
            "Consúltalas aquí: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Português",
            "2 observações novas foram escritas em *table_a*. Categorias: Camp, Río. "
            "Veja-as aqui: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Nederlands",
            "2 nieuwe waarnemingen zijn weggeschreven naar *table_a*. "
            "Categorieën: Camp, Río. "
            "Bekijk ze hier: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Swahili",
            "2 rekodi mpya za uchunguzi zimeandikwa kwenye *table_a*. "
            "Kategoria: Camp, Río. "
            "Zitazame hapa: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Thai",
            "2 การสังเกต ใหม่ถูกเขียนลงใน *table_a*. หมวดหมู่: Camp, Río. "
            "ดูได้ที่นี่: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
    ],
)
def test_observations_and_categories_are_translated(language, expected):
    statistics = {
        "new_records": 2,
        "data_type": "observations",
        "filter_column": "categories",
        "list_of_values": {"Camp": 1, "Río": 1},
    }
    message = build_dataset_update_message(
        statistics, "table_a", instance_slug="springfield", language=language
    )
    assert message == expected


def test_observations_area_sentence_agrees():
    message = build_dataset_update_message(
        {"new_records": 2, "data_type": "Observations"},
        "table_a",
        bbox=[[-61.8, 17.3], [-61.5, 17.6]],
        language="Español",
    )
    assert message == (
        "2 observaciones nuevas fueron detectadas dentro de un área de interés de "
        "[[-61.8, 17.3], [-61.5, 17.6]] y escritas en *table_a*."
    )


def test_unknown_data_type_and_column_pass_through():
    message = build_dataset_update_message(
        {
            "new_records": 2,
            "data_type": "envíos",
            "filter_column": "tipo de amenaza",
            "list_of_values": ["minería"],
        },
        "table_a",
        language="Español",
    )
    assert message == (
        "2 envíos nuevos fueron escritos en *table_a*. Tipo de amenaza: minería."
    )


@pytest.mark.parametrize(
    ("language", "expected"),
    [
        (
            "English",
            "1 new observation was written to *table_a*. Category: Camp. "
            "View it here: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Español",
            "1 observación nueva fue escrita en *table_a*. Categoría: Camp. "
            "Consúltala aquí: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Português",
            "1 observação nova foi escrita em *table_a*. Categoria: Camp. "
            "Veja-a aqui: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Nederlands",
            "1 nieuwe waarneming is weggeschreven naar *table_a*. Categorie: Camp. "
            "Bekijk ze hier: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Swahili",
            "1 rekodi mpya ya uchunguzi imeandikwa kwenye *table_a*. "
            "Kategoria: Camp. "
            "Itazame hapa: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
        (
            "Thai",
            "1 การสังเกต ใหม่ถูกเขียนลงใน *table_a*. หมวดหมู่: Camp. "
            "ดูได้ที่นี่: https://explorer.springfield.guardianconnector.net/map/table_a",
        ),
    ],
)
def test_one_observation_is_singular(language, expected):
    # "categories" is what the flow passes when no category filter is set.
    statistics = {
        "new_records": 1,
        "data_type": "observations",
        "filter_column": "categories",
        "list_of_values": {"Camp": 1},
    }
    message = build_dataset_update_message(
        statistics, "table_a", instance_slug="springfield", language=language
    )
    assert message == expected


@pytest.mark.parametrize(
    ("language", "expected"),
    [
        ("English", "1 new record was written to *table_a*."),
        ("Español", "1 registro nuevo fue escrito en *table_a*."),
        ("Português", "1 registro novo foi escrito em *table_a*."),
        ("Nederlands", "1 nieuwe registratie is weggeschreven naar *table_a*."),
        ("Swahili", "1 rekodi mpya imeandikwa kwenye *table_a*."),
    ],
)
def test_one_record_is_singular(language, expected):
    assert (
        build_dataset_update_message({"new_records": 1}, "table_a", language=language)
        == expected
    )


def test_one_record_area_sentence():
    message = build_dataset_update_message(
        {"new_records": 1, "data_type": "observations"},
        "table_a",
        bbox=[[-61.8, 17.3], [-61.5, 17.6]],
        language="Português",
    )
    assert message == (
        "1 observação nova foi detectada dentro de uma área de interesse de "
        "[[-61.8, 17.3], [-61.5, 17.6]] e escrita em *table_a*."
    )


def test_custom_data_type_keeps_plural_wording():
    assert build_dataset_update_message(
        {"new_records": 1, "data_type": "parcels"}, "table_a"
    ) == ("1 new parcels were written to *table_a*.")


BBOX = [[-61.8, 17.3], [-61.5, 17.6]]
AREA = "[[-61.8, 17.3], [-61.5, 17.6]]"


@pytest.mark.parametrize(
    ("language", "count", "expected"),
    [
        (
            "English",
            4,
            f"4 new features were detected within an area of interest of {AREA} "
            "and written to *gov_parcels*.",
        ),
        (
            "English",
            1,
            f"1 new feature was detected within an area of interest of {AREA} "
            "and written to *gov_parcels*.",
        ),
        (
            "Español",
            1,
            f"1 elemento nuevo fue detectado dentro de un área de interés de {AREA} "
            "y escrito en *gov_parcels*.",
        ),
        (
            "Português",
            4,
            f"4 feições novas foram detectadas dentro de uma área de interesse de "
            f"{AREA} e escritas em *gov_parcels*.",
        ),
        (
            "Português",
            1,
            f"1 feição nova foi detectada dentro de uma área de interesse de {AREA} "
            "e escrita em *gov_parcels*.",
        ),
        (
            "Nederlands",
            4,
            f"4 nieuwe objecten zijn gedetecteerd binnen een interessegebied van "
            f"{AREA} en weggeschreven naar *gov_parcels*.",
        ),
        (
            "Nederlands",
            1,
            f"1 nieuw object is gedetecteerd binnen een interessegebied van {AREA} "
            "en weggeschreven naar *gov_parcels*.",
        ),
        (
            "Swahili",
            4,
            f"4 rekodi mpya za kijiografia zimegunduliwa ndani ya eneo la maslahi la "
            f"{AREA} na kuandikwa kwenye *gov_parcels*.",
        ),
        (
            "Swahili",
            1,
            f"1 rekodi mpya ya kijiografia imegunduliwa ndani ya eneo la maslahi la "
            f"{AREA} na kuandikwa kwenye *gov_parcels*.",
        ),
        (
            "Thai",
            4,
            f"4 ข้อมูลเชิงพื้นที่ ใหม่ถูกตรวจพบในพื้นที่ที่สนใจ {AREA} และถูกเขียนลงใน *gov_parcels*.",
        ),
    ],
)
def test_features_are_translated(language, count, expected):
    message = build_dataset_update_message(
        {"new_records": count, "data_type": "features"},
        "gov_parcels",
        bbox=BBOX,
        language=language,
    )
    assert message == expected
