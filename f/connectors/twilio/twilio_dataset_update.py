# twilio~=9.4
# requests~=2.32.3

import json
import logging
from typing import TypedDict

from f.common_logic.db_operations import (
    USE_EXISTING_DATASET,
    DynSelect_db_table_name,
    postgresql,
    resolve_db_table_name,
)
from f.common_logic.db_operations import (
    existing_db_table_name as list_dataset_tables,
)


# https://hub.windmill.dev/resource_types/274/twilio_message_template
class twilio_message_template(TypedDict):
    account_sid: str
    auth_token: str
    origin_number: str
    recipients: list[str]
    content_sid: str
    messaging_service_sid: str


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Fixed wording. "written", "area", and "view" fit any data_type word. Known
# data types ("records", "observations", "features") have their own word in each language,
# and their own sentences where the defaults would not agree with that word
# (e.g. Spanish "observaciones nuevas fueron escritas"). "one" holds the
# wording for a count of 1. Labels are (singular, plural), chosen by how many
# values follow. Any other data_type, and any filter_column without a label
# here, pass through as given and always use the plural wording.
_PHRASES = {
    "English": {
        "written": "{count} new {data_type} were written to {table}.",
        "area": (
            "{count} new {data_type} were detected within an area of interest "
            "of {area} and written to {table}."
        ),
        "view": "View them here: {url}",
        "data_types": {
            "records": {
                "data_type": "records",
                "one": {
                    "written": "{count} new record was written to {table}.",
                    "area": (
                        "{count} new record was detected within an area of "
                        "interest of {area} and written to {table}."
                    ),
                    "view": "View it here: {url}",
                },
            },
            "observations": {
                "data_type": "observations",
                "one": {
                    "written": "{count} new observation was written to {table}.",
                    "area": (
                        "{count} new observation was detected within an area of "
                        "interest of {area} and written to {table}."
                    ),
                    "view": "View it here: {url}",
                },
            },
            "features": {
                "data_type": "features",
                "one": {
                    "written": "{count} new feature was written to {table}.",
                    "area": (
                        "{count} new feature was detected within an area of "
                        "interest of {area} and written to {table}."
                    ),
                    "view": "View it here: {url}",
                },
            },
        },
        "labels": {"category": ("category", "categories")},
    },
    "Español": {
        "written": "{count} {data_type} nuevos fueron escritos en {table}.",
        "area": (
            "{count} {data_type} nuevos fueron detectados dentro de un área de "
            "interés de {area} y escritos en {table}."
        ),
        "view": "Consúltalos aquí: {url}",
        "data_types": {
            "records": {
                "data_type": "registros",
                "one": {
                    "written": "{count} registro nuevo fue escrito en {table}.",
                    "area": (
                        "{count} registro nuevo fue detectado dentro de un área "
                        "de interés de {area} y escrito en {table}."
                    ),
                    "view": "Consúltalo aquí: {url}",
                },
            },
            "observations": {
                "data_type": "observaciones",
                "one": {
                    "written": "{count} observación nueva fue escrita en {table}.",
                    "area": (
                        "{count} observación nueva fue detectada dentro de un área "
                        "de interés de {area} y escrita en {table}."
                    ),
                    "view": "Consúltala aquí: {url}",
                },
                "written": "{count} {data_type} nuevas fueron escritas en {table}.",
                "area": (
                    "{count} {data_type} nuevas fueron detectadas dentro de un "
                    "área de interés de {area} y escritas en {table}."
                ),
                "view": "Consúltalas aquí: {url}",
            },
            "features": {
                "data_type": "elementos",
                "one": {
                    "written": "{count} elemento nuevo fue escrito en {table}.",
                    "area": (
                        "{count} elemento nuevo fue detectado dentro de un área "
                        "de interés de {area} y escrito en {table}."
                    ),
                    "view": "Consúltalo aquí: {url}",
                },
            },
        },
        "labels": {"category": ("categoría", "categorías")},
    },
    "Português": {
        "written": "{count} {data_type} novos foram escritos em {table}.",
        "area": (
            "{count} {data_type} novos foram detectados dentro de uma área de "
            "interesse de {area} e escritos em {table}."
        ),
        "view": "Veja-os aqui: {url}",
        "data_types": {
            "records": {
                "data_type": "registros",
                "one": {
                    "written": "{count} registro novo foi escrito em {table}.",
                    "area": (
                        "{count} registro novo foi detectado dentro de uma área "
                        "de interesse de {area} e escrito em {table}."
                    ),
                    "view": "Veja-o aqui: {url}",
                },
            },
            "observations": {
                "data_type": "observações",
                "one": {
                    "written": "{count} observação nova foi escrita em {table}.",
                    "area": (
                        "{count} observação nova foi detectada dentro de uma área "
                        "de interesse de {area} e escrita em {table}."
                    ),
                    "view": "Veja-a aqui: {url}",
                },
                "written": "{count} {data_type} novas foram escritas em {table}.",
                "area": (
                    "{count} {data_type} novas foram detectadas dentro de uma "
                    "área de interesse de {area} e escritas em {table}."
                ),
                "view": "Veja-as aqui: {url}",
            },
            "features": {
                "data_type": "feições",
                "one": {
                    "written": "{count} feição nova foi escrita em {table}.",
                    "area": (
                        "{count} feição nova foi detectada dentro de uma área "
                        "de interesse de {area} e escrita em {table}."
                    ),
                    "view": "Veja-a aqui: {url}",
                },
                "written": "{count} {data_type} novas foram escritas em {table}.",
                "area": (
                    "{count} {data_type} novas foram detectadas dentro de uma "
                    "área de interesse de {area} e escritas em {table}."
                ),
                "view": "Veja-as aqui: {url}",
            },
        },
        "labels": {"category": ("categoria", "categorias")},
    },
    "Nederlands": {
        "written": "{count} nieuwe {data_type} zijn weggeschreven naar {table}.",
        "area": (
            "{count} nieuwe {data_type} zijn gedetecteerd binnen een "
            "interessegebied van {area} en weggeschreven naar {table}."
        ),
        "view": "Bekijk ze hier: {url}",
        "data_types": {
            "records": {
                "data_type": "registraties",
                "one": {
                    "written": "{count} nieuwe registratie is weggeschreven naar {table}.",
                    "area": (
                        "{count} nieuwe registratie is gedetecteerd binnen een "
                        "interessegebied van {area} en weggeschreven naar {table}."
                    ),
                },
            },
            "observations": {
                "data_type": "waarnemingen",
                "one": {
                    "written": "{count} nieuwe waarneming is weggeschreven naar {table}.",
                    "area": (
                        "{count} nieuwe waarneming is gedetecteerd binnen een "
                        "interessegebied van {area} en weggeschreven naar {table}."
                    ),
                },
            },
            "features": {
                "data_type": "objecten",
                "one": {
                    "written": "{count} nieuw object is weggeschreven naar {table}.",
                    "area": (
                        "{count} nieuw object is gedetecteerd binnen een "
                        "interessegebied van {area} en weggeschreven naar {table}."
                    ),
                },
            },
        },
        "labels": {"category": ("categorie", "categorieën")},
    },
    "Swahili": {
        "written": "{count} {data_type} mpya zimeandikwa kwenye {table}.",
        "area": (
            "{count} {data_type} mpya zimegunduliwa ndani ya eneo la maslahi "
            "la {area} na kuandikwa kwenye {table}."
        ),
        "view": "Zitazame hapa: {url}",
        "data_types": {
            "records": {
                "data_type": "rekodi",
                "one": {
                    "written": "{count} rekodi mpya imeandikwa kwenye {table}.",
                    "area": (
                        "{count} rekodi mpya imegunduliwa ndani ya eneo la maslahi "
                        "la {area} na kuandikwa kwenye {table}."
                    ),
                    "view": "Itazame hapa: {url}",
                },
            },
            "observations": {
                "data_type": "rekodi za uchunguzi",
                "one": {
                    "written": "{count} rekodi mpya ya uchunguzi imeandikwa kwenye {table}.",
                    "area": (
                        "{count} rekodi mpya ya uchunguzi imegunduliwa ndani ya eneo "
                        "la maslahi la {area} na kuandikwa kwenye {table}."
                    ),
                    "view": "Itazame hapa: {url}",
                },
                "written": "{count} rekodi mpya za uchunguzi zimeandikwa kwenye {table}.",
                "area": (
                    "{count} rekodi mpya za uchunguzi zimegunduliwa ndani ya eneo "
                    "la maslahi la {area} na kuandikwa kwenye {table}."
                ),
            },
            "features": {
                "data_type": "rekodi za kijiografia",
                "one": {
                    "written": "{count} rekodi mpya ya kijiografia imeandikwa kwenye {table}.",
                    "area": (
                        "{count} rekodi mpya ya kijiografia imegunduliwa ndani ya eneo "
                        "la maslahi la {area} na kuandikwa kwenye {table}."
                    ),
                    "view": "Itazame hapa: {url}",
                },
                "written": "{count} rekodi mpya za kijiografia zimeandikwa kwenye {table}.",
                "area": (
                    "{count} rekodi mpya za kijiografia zimegunduliwa ndani ya eneo "
                    "la maslahi la {area} na kuandikwa kwenye {table}."
                ),
            },
        },
        "labels": {"category": ("kategoria", "kategoria")},
    },
    "Thai": {
        "written": "{count} {data_type} ใหม่ถูกเขียนลงใน {table}.",
        "area": (
            "{count} {data_type} ใหม่ถูกตรวจพบในพื้นที่ที่สนใจ {area} และถูกเขียนลงใน {table}."
        ),
        "view": "ดูได้ที่นี่: {url}",
        "data_types": {
            "records": {"data_type": "รายการ"},
            "observations": {"data_type": "การสังเกต"},
            "features": {"data_type": "ข้อมูลเชิงพื้นที่"},
        },
        "labels": {"category": ("หมวดหมู่", "หมวดหมู่")},
    },
}


def db_table_name(db: postgresql | None = None):
    """Windmill dynamic select. Only `db` is an argument, so the picker does not wait on the other fields."""
    return list_dataset_tables(db)


def _initcap_first_word(text: str) -> str:
    first, space, rest = text.partition(" ")
    return first[:1].upper() + first[1:] + space + rest


def _plain(value) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


# Label keys, so a caller may pass a label in either number.
_LABEL_KEYS = {"category": "category", "categories": "category"}


def _value_list(list_of_values) -> list[str]:
    # A dict maps each value to its count; the message lists the values.
    if isinstance(list_of_values, (list, tuple, dict)):
        return [text for item in list_of_values if (text := _plain(item))]
    text = _plain(list_of_values)
    return [text] if text else []


def _format_bbox(bbox) -> str | None:
    """Return the bbox text for "an area of interest of <bbox>"."""
    if bbox is None or bbox == "" or bbox == []:
        return None
    parsed = bbox
    if isinstance(bbox, str):
        text = bbox.strip()
        if not text:
            return None
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            return text
    if isinstance(parsed, (list, tuple)):
        return json.dumps(parsed)
    return _plain(parsed)


def _phrases(language: str | None) -> dict[str, str]:
    selected = language or "English"
    phrases = _PHRASES.get(selected)
    if phrases is None:
        choices = ", ".join(_PHRASES)
        raise ValueError(f"language must be one of: {choices}.")
    return phrases


def apply_filter_value(data_statistics: dict, filter_value: str | None) -> dict:
    """Narrow ``data_statistics`` to the records with one value of ``filter_column``.

    ``list_of_values`` must map each value to its count. The value is matched
    ignoring case and surrounding spaces. ``new_records`` becomes that value's
    count, or 0 when no new records have it.
    """
    wanted = _plain(filter_value)
    if wanted is None:
        return data_statistics
    counts = data_statistics.get("list_of_values")
    if not isinstance(counts, dict):
        raise TypeError(
            "filter_value needs data_statistics.list_of_values to map each value "
            "to its count."
        )
    for value, count in counts.items():
        if (_plain(value) or "").casefold() == wanted.casefold():
            return {**data_statistics, "new_records": count, "list_of_values": [value]}
    return {**data_statistics, "new_records": 0, "list_of_values": [wanted]}


def build_dataset_update_message(
    data_statistics: dict,
    db_table_name: str,
    instance_slug: str | None = None,
    bbox: str | list | None = None,
    language: str | None = None,
) -> str:
    """Build the WhatsApp body for one dataset write.

    The Twilio content template wraps ``{{1}}`` in a fixed English header and
    footer; this function builds the text for ``{{1}}``.
    Optional clauses are left out here. ``language`` selects the wording.
    ``data_type`` "records" (the default), "observations", and "features", and
    ``filter_column`` "category" and "categories", are translated; other
    values pass through as given. ``filter_column`` and ``list_of_values`` are
    included only when both are set. The map link is included only when
    ``instance_slug`` is set.
    ``bbox`` switches the first sentence to the area-of-interest form.
    """
    new_records = data_statistics.get("new_records")
    if new_records is None:
        raise ValueError("data_statistics.new_records is required.")

    phrases = _phrases(language)
    data_type = _plain(data_statistics.get("data_type")) or "records"
    known = phrases["data_types"].get(data_type.casefold())
    if known:
        wording = {**phrases, **known}
        if new_records == 1:
            wording.update(known.get("one", {}))
    else:
        wording = {**phrases, "data_type": data_type}
    area = _format_bbox(bbox)
    fields = {
        "count": new_records,
        "data_type": wording["data_type"],
        "table": f"*{db_table_name}*",
        "area": area,
    }
    message = wording["area" if area else "written"].format(**fields)

    filter_column = _plain(data_statistics.get("filter_column"))
    values = _value_list(data_statistics.get("list_of_values"))
    if filter_column and values:
        label = filter_column
        forms = phrases["labels"].get(_LABEL_KEYS.get(filter_column.casefold()))
        if forms:
            label = forms[0] if len(values) == 1 else forms[1]
        message += f" {_initcap_first_word(label)}: {', '.join(values)}."

    slug = _plain(instance_slug)
    if slug:
        url = f"https://explorer.{slug}.guardianconnector.net/map/{db_table_name}"
        message += f" {wording['view'].format(url=url)}"
    return message


def main(
    data_statistics: dict,
    db_table_name: DynSelect_db_table_name,
    twilio_message_template: twilio_message_template,
    db: postgresql | None = None,
    instance_slug: str | None = None,
    bbox: str | list | None = None,
    language: str = "English",
    filter_value: str | None = None,
):
    if isinstance(db, dict):
        db_table_name = resolve_db_table_name(
            db, USE_EXISTING_DATASET, selected_table=db_table_name
        )
    data_statistics = apply_filter_value(data_statistics, filter_value)
    if data_statistics.get("new_records") == 0:
        logger.info("No new records to report. Skipping Twilio message.")
        return None

    message = build_dataset_update_message(
        data_statistics, db_table_name, instance_slug, bbox, language
    )
    send_twilio_message(twilio_message_template, message)
    return message


def send_twilio_message(twilio_message_template, message: str):
    """Send ``message`` as content variable ``{{1}}`` to each recipient."""
    from twilio.rest import Client as TwilioClient

    client = TwilioClient(
        twilio_message_template["account_sid"], twilio_message_template["auth_token"]
    )
    content_variables = json.dumps({"1": message})
    recipients = twilio_message_template.get("recipients", [])
    logger.info(f"Sending Twilio messages to {len(recipients)} recipients.")

    for recipient in recipients:
        client.messages.create(
            content_sid=twilio_message_template.get("content_sid"),
            content_variables=content_variables,
            messaging_service_sid=twilio_message_template.get("messaging_service_sid"),
            to=recipient,
            from_=twilio_message_template["origin_number"],
        )

    logger.info("Twilio messages sent successfully.")
