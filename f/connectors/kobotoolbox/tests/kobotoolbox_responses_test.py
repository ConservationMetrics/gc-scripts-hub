import csv
from pathlib import Path

import psycopg
import pytest

from f.common_logic.db_operations import USE_EXISTING_DATASET
from f.connectors.kobotoolbox.kobotoolbox_responses import (
    extract_form_labels,
    flatten_kobotoolbox_submission,
    main,
    transform_kobotoolbox_form_data,
)


def _label_rows_by(*, rows, **filters):
    return [
        row
        for row in rows
        if all(row.get(key) == value for key, value in filters.items())
    ]


def test_extract_form_labels__survey_question_name_is_none():
    metadata = {
        "content": {
            "survey": [
                {
                    "name": "tree_height",
                    "type": "integer",
                    "label": ["Tree height"],
                }
            ],
            "choices": [],
            "translations": [None],
        }
    }

    rows = extract_form_labels(form_metadata=metadata)
    survey = _label_rows_by(rows=rows, type="survey", name="tree_height")
    assert len(survey) == 1
    assert survey[0]["question_name"] is None
    assert survey[0]["label"] == "Tree height"


def test_extract_form_labels__choice_scoped_to_question():
    metadata = {
        "content": {
            "survey": [
                {
                    "name": "I_like_this_tree_because",
                    "type": "select_multiple",
                    "select_from_list_name": "tree_reasons",
                    "label": ["Why do you like this tree?"],
                }
            ],
            "choices": [
                {
                    "list_name": "tree_reasons",
                    "name": "shade",
                    "label": ["Shade"],
                }
            ],
            "translations": [None],
        }
    }

    rows = extract_form_labels(form_metadata=metadata)
    choices = _label_rows_by(rows=rows, type="choices", name="shade")
    assert len(choices) == 1
    assert choices[0]["question_name"] == "I_like_this_tree_because"
    assert choices[0]["label"] == "Shade"


def test_extract_form_labels__disambiguates_reused_choice_names():
    metadata = {
        "content": {
            "survey": [
                {
                    "name": "Traditional_knowledge",
                    "type": "select_one",
                    "select_from_list_name": "knowledge_scale",
                    "label": ["Traditional knowledge"],
                },
                {
                    "name": "Frequency",
                    "type": "select_one",
                    "select_from_list_name": "frequency_scale",
                    "label": ["Frequency"],
                },
            ],
            "choices": [
                {
                    "list_name": "knowledge_scale",
                    "name": "2",
                    "label": ["In the past"],
                },
                {
                    "list_name": "frequency_scale",
                    "name": "2",
                    "label": ["Frequently"],
                },
            ],
            "translations": [None],
        }
    }

    rows = extract_form_labels(form_metadata=metadata)
    knowledge = _label_rows_by(
        rows=rows, type="choices", name="2", question_name="Traditional_knowledge"
    )
    frequency = _label_rows_by(
        rows=rows, type="choices", name="2", question_name="Frequency"
    )
    assert len(knowledge) == 1
    assert knowledge[0]["label"] == "In the past"
    assert len(frequency) == 1
    assert frequency[0]["label"] == "Frequently"
    assert knowledge[0]["_id"] != frequency[0]["_id"]


def test_extract_form_labels__shared_list_duplicates_per_question():
    metadata = {
        "content": {
            "survey": [
                {
                    "name": "condition_a",
                    "type": "select_one",
                    "select_from_list_name": "yes_no",
                    "label": ["Condition A"],
                },
                {
                    "name": "condition_b",
                    "type": "select_one",
                    "select_from_list_name": "yes_no",
                    "label": ["Condition B"],
                },
            ],
            "choices": [
                {"list_name": "yes_no", "name": "yes", "label": ["Yes"]},
            ],
            "translations": [None],
        }
    }

    rows = extract_form_labels(form_metadata=metadata)
    choices = _label_rows_by(rows=rows, type="choices", name="yes")
    assert {row["question_name"] for row in choices} == {
        "condition_a",
        "condition_b",
    }
    assert all(row["label"] == "Yes" for row in choices)
    assert len({row["_id"] for row in choices}) == 2


def test_extract_form_labels__multilang_includes_question_name():
    metadata = {
        "content": {
            "survey": [
                {
                    "name": "I_like_this_tree_because",
                    "type": "select_multiple",
                    "select_from_list_name": "tree_reasons",
                    "label": ["Why?", "¿Por qué?"],
                }
            ],
            "choices": [
                {
                    "list_name": "tree_reasons",
                    "name": "shade",
                    "label": ["Shade", "Sombra"],
                }
            ],
            "translations": ["English (en)", "Spanish (es)"],
        }
    }

    rows = extract_form_labels(form_metadata=metadata)
    en = _label_rows_by(
        rows=rows, type="choices", name="shade", language="en"
    )
    es = _label_rows_by(
        rows=rows, type="choices", name="shade", language="es"
    )
    assert len(en) == 1
    assert en[0]["question_name"] == "I_like_this_tree_because"
    assert en[0]["label"] == "Shade"
    assert len(es) == 1
    assert es[0]["question_name"] == "I_like_this_tree_because"
    assert es[0]["label"] == "Sombra"


def test_script_e2e(koboserver, pg_database, tmp_path):
    asset_storage = tmp_path / "datalake"
    table_name = "kobo_responses"

    main(
        kobotoolbox=koboserver.account,
        form_id=koboserver.form_id,
        db=pg_database,
        db_table_name=table_name,
        attachment_root=asset_storage,
    )

    # Attachments are saved to disk
    assert (asset_storage / table_name / "attachments" / "1637241249813.jpg").exists()

    # Metadata is saved to disk
    assert (asset_storage / table_name / f"{table_name}_metadata.json").exists()
    with open(asset_storage / table_name / f"{table_name}_metadata.json") as f:
        metadata = f.read()
    assert all(
        key in metadata for key in ["name", "uid", "owner__username", "data", "content"]
    )

    # CSV artifact is also saved to disk
    csv_file = asset_storage / table_name / f"{table_name}.csv"
    assert csv_file.exists()

    # Survey responses are written to a SQL Table
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            assert cursor.fetchone()[0] == 3

            # Check that the coordinates of a fixture entry are stored as a Point,
            # and that the coordinates are reversed (longitude, latitude).
            cursor.execute(
                f"SELECT g__type, g__coordinates FROM {table_name} WHERE source_id = '124961136'"
            )
            assert cursor.fetchone() == ("Point", "[-122.0109429, 36.97012]")

            # Check that meta/instanceID was sanitized to instanceID__meta
            cursor.execute(
                f"SELECT \"instanceID__meta\" FROM {table_name} WHERE source_id = '124961136'"
            )
            assert cursor.fetchone() == ("uuid:e58da38d-3eee-4bd7-8512-4a97ea8fbb01",)

            # Check that the mapping column was created
            cursor.execute(
                f"SELECT COUNT(*) FROM {table_name}__columns WHERE original_column = 'meta/instanceID' AND sql_column = 'instanceID__meta'"
            )
            assert cursor.fetchone()[0] == 1

    # Form labels are written to a SQL Table
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            # (4 survey + 4 choices) × 3 languages = 24 rows
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}__labels")
            assert cursor.fetchone()[0] == 24

            # Verify specific translations for survey items
            cursor.execute(
                f"""
                SELECT label, question_name FROM {table_name}__labels 
                WHERE name = 'Record_your_current_location' AND language = 'en'
                """
            )
            assert cursor.fetchone() == ("Record your current location", None)

            cursor.execute(
                f"""
                SELECT label FROM {table_name}__labels 
                WHERE name = 'Record_your_current_location' AND language = 'es'
                """
            )
            assert cursor.fetchone()[0] == "Registre la ubicación actual"

            cursor.execute(
                f"""
                SELECT label FROM {table_name}__labels 
                WHERE name = 'Record_your_current_location' AND language = 'pt'
                """
            )
            assert cursor.fetchone()[0] == "Registre a localização atual"

            cursor.execute(
                f"""
                SELECT label FROM {table_name}__labels 
                WHERE name = 'Estimate_height_of_your_tree_in_meters' AND language = 'en'
                """
            )
            assert (
                cursor.fetchone()[0] == "Estimate the height of your tree (in meters)"
            )

            # Verify specific translations for choice items
            cursor.execute(
                f"""
                SELECT label, question_name FROM {table_name}__labels 
                WHERE name = 'shade' AND language = 'es'
                """
            )
            assert cursor.fetchone() == ("Sombra", "I_like_this_tree_because")

            cursor.execute(
                f"""
                SELECT label, question_name FROM {table_name}__labels 
                WHERE name = 'wildlife_habitat' AND language = 'pt'
                """
            )
            assert cursor.fetchone() == (
                "Habitat da vida selvagem",
                "I_like_this_tree_because",
            )

            # Check that the type is set for survey / choice items
            cursor.execute(
                f"""
                SELECT DISTINCT type FROM {table_name}__labels 
                WHERE name = 'Record_your_current_location'
                """
            )
            assert cursor.fetchone()[0] == "survey"

            cursor.execute(
                f"""
                SELECT DISTINCT type FROM {table_name}__labels 
                WHERE name = 'shade'
                """
            )
            assert cursor.fetchone()[0] == "choices"


def test_script_e2e__no_translations(koboserver_no_translations, pg_database, tmp_path):
    asset_storage = tmp_path / "datalake"
    table_name = "kobo_no_translations"

    main(
        kobotoolbox=koboserver_no_translations.account,
        form_id=koboserver_no_translations.form_id,
        db=pg_database,
        db_table_name=table_name,
        attachment_root=asset_storage,
    )

    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            # Confirm that for the labels table, there is only a labels column, no language suffix
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}__labels")
            assert cursor.fetchone()[0] == 8
            cursor.execute(
                f"""
                SELECT label, question_name FROM {table_name}__labels
                WHERE name = 'Record_your_current_location'
                """
            )
            assert cursor.fetchone() == ("Record your current location", None)
            cursor.execute(
                f"""
                SELECT label, question_name FROM {table_name}__labels
                WHERE name = 'shade'
                """
            )
            assert cursor.fetchone() == ("Shade", "I_like_this_tree_because")


def test_script_e2e__no_submissions(koboserver_no_submissions, pg_database, tmp_path):
    asset_storage = tmp_path / "datalake"
    table_name = "kobo_no_submissions"

    # A zero-submission pull must not raise
    main(
        kobotoolbox=koboserver_no_submissions.account,
        form_id=koboserver_no_submissions.form_id,
        db=pg_database,
        db_table_name=table_name,
        attachment_root=asset_storage,
    )

    # No CSV artifact is written when there are no submissions
    assert not (asset_storage / table_name / f"{table_name}.csv").exists()

    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            # No response table is created
            cursor.execute("SELECT to_regclass(%s)", (f"public.{table_name}",))
            assert cursor.fetchone()[0] is None

            # Labels are still written even when there are no submissions
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}__labels")
            assert cursor.fetchone()[0] == 24


def test_transform_kobotoolbox_form_data_from_csv():
    csv_path = Path(__file__).parent / "assets" / "kobotoolbox_submissions.csv"
    with csv_path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f, delimiter=";")
        data = [dict(row) for row in reader]

    form_name = "Test Form"
    result = transform_kobotoolbox_form_data(form_data=data, form_name=form_name)

    for submission in result:
        assert submission["dataset_name"] == form_name
        assert submission["data_source"] == "KoboToolbox"
        assert "g__type" in submission
        assert submission["g__type"] == "Point"
        assert "g__coordinates" in submission

    assert result[0]["g__coordinates"] == [-55.963451, 2.164341]


def test_pagination(koboserver_with_pagination, pg_database, tmp_path):
    """Test that pagination correctly fetches all records across multiple pages."""
    asset_storage = tmp_path / "datalake"
    table_name = "kobo_pagination_test"

    main(
        kobotoolbox=koboserver_with_pagination.account,
        form_id=koboserver_with_pagination.form_id,
        db=pg_database,
        db_table_name=table_name,
        attachment_root=asset_storage,
    )

    # Verify all submissions were fetched and stored
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            # All 3 submissions from fixture should be present
            assert cursor.fetchone()[0] == 3

            # Verify that specific records from different "pages" are present
            cursor.execute(f"SELECT source_id FROM {table_name} ORDER BY source_id")
            ids = [row[0] for row in cursor.fetchall()]
            assert "124961136" in ids
            assert "125283733" in ids
            assert "125340283" in ids


def test_flatten_kobotoolbox_submission__repeat_group():
    submission = {
        "household_members": [
            {
                "household_members/group_fixture_member_1/group_fixture_member_1_name": "Person One",
                "household_members/group_fixture_member_1/group_fixture_member_1_age": "25",
            },
            {
                "household_members/group_fixture_member_1/group_fixture_member_1_name": "Person Two",
                "household_members/group_fixture_member_1/group_fixture_member_1_age": "30",
            },
        ],
    }
    result = flatten_kobotoolbox_submission(submission=submission)

    assert "household_members" not in result
    assert result["household_members/1/group_fixture_member_1_name"] == "Person One"
    assert result["household_members/1/group_fixture_member_1_age"] == "25"
    assert result["household_members/2/group_fixture_member_1_name"] == "Person Two"
    assert result["household_members/2/group_fixture_member_1_age"] == "30"


def test_flatten_kobotoolbox_submission__field_list_dict():
    submission = {
        "dwelling_counts": {
            "dwelling_counts/group_fixture_house/group_fixture_house_adults": "2",
            "dwelling_counts/group_fixture_house/group_fixture_house_children": "1",
        },
    }
    result = flatten_kobotoolbox_submission(submission=submission)

    assert "dwelling_counts" not in result
    assert result["dwelling_counts/1/group_fixture_house_adults"] == "2"
    assert result["dwelling_counts/1/group_fixture_house_children"] == "1"


def test_flatten_kobotoolbox_submission__preserves_system_fields():
    submission = {
        "_id": 1,
        "_geolocation": [10.0, 20.0],
        "_attachments": [
            {"download_url": "http://example.org/file.jpg", "filename": "file.jpg"}
        ],
        "_validation_status": {},
        "_tags": [],
        "summary_counts/adults": "2",
        "household_members": [],
    }
    result = flatten_kobotoolbox_submission(submission=submission)

    assert result["_id"] == 1
    assert result["_geolocation"] == [10.0, 20.0]
    assert result["_attachments"] == submission["_attachments"]
    assert result["_validation_status"] == {}
    assert result["_tags"] == []
    assert result["summary_counts/adults"] == "2"
    assert result["household_members"] == []


def test_flatten_kobotoolbox_submission__deeply_nested_repeat():
    """A repeat group nested inside another repeat group must flatten all the way down.

    Kobo emits the inner repeat as a slash-keyed ``list[dict]`` under each outer
    row, so the flattener has to recurse instead of leaving the inner list as a
    JSON blob under ``first_group/{i}/second_group``.
    """
    submission = {
        "first_group": [
            {
                "first_group/second_group": [
                    {
                        "first_group/second_group/group_er3uf83_row/group_er3uf83_row_column": "John",
                        "first_group/second_group/group_er3uf83_row/group_er3uf83_row_second_column": "Doe",
                    },
                    {
                        "first_group/second_group/group_er3uf83_row/group_er3uf83_row_column": "Jane",
                        "first_group/second_group/group_er3uf83_row/group_er3uf83_row_second_column": "Doe",
                    },
                ]
            },
            {
                "first_group/second_group": [
                    {
                        "first_group/second_group/group_er3uf83_row/group_er3uf83_row_column": "Foo",
                        "first_group/second_group/group_er3uf83_row/group_er3uf83_row_second_column": "Bar",
                    },
                ]
            },
        ],
    }
    result = flatten_kobotoolbox_submission(submission=submission)

    assert "first_group" not in result
    # Nothing should remain as a nested container once fully flattened.
    assert not any(isinstance(v, (list, dict)) for v in result.values())
    assert result["first_group/1/second_group/1/group_er3uf83_row_column"] == "John"
    assert result["first_group/1/second_group/2/group_er3uf83_row_column"] == "Jane"
    assert (
        result["first_group/1/second_group/2/group_er3uf83_row_second_column"] == "Doe"
    )
    assert result["first_group/2/second_group/1/group_er3uf83_row_column"] == "Foo"
    assert (
        result["first_group/2/second_group/1/group_er3uf83_row_second_column"] == "Bar"
    )


def test_script_e2e__nested_repeats(koboserver_nested, pg_database, tmp_path):
    asset_storage = tmp_path / "datalake"
    table_name = "kobo_nested_repeats"

    main(
        kobotoolbox=koboserver_nested.account,
        form_id=koboserver_nested.form_id,
        db=pg_database,
        db_table_name=table_name,
        attachment_root=asset_storage,
    )

    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            assert cursor.fetchone()[0] == 3

            cursor.execute(
                f'SELECT "group_fixture_member_1_name__1__household_members" '
                f"FROM {table_name} WHERE source_id = '900001'"
            )
            assert cursor.fetchone()[0] == "Person One"

            cursor.execute(
                f'SELECT "group_fixture_house_adults__1__dwelling_counts" '
                f"FROM {table_name} WHERE source_id = '900002'"
            )
            assert cursor.fetchone()[0] == "2"

            # A repeat nested inside a repeat is flattened all the way down, so
            # even the innermost leaf lands in its own reversed/underscored column.
            cursor.execute(
                f'SELECT "group_er3uf83_row_column__2__second_group__1__first_group" '
                f"FROM {table_name} WHERE source_id = '900003'"
            )
            assert cursor.fetchone()[0] == "Jane"


def test_use_existing_dataset_requires_a_real_table(pg_database):
    with pytest.raises(ValueError, match="does not exist"):
        main(
            kobotoolbox={"server_url": "https://example.test", "api_key": "x"},
            form_id="form",
            db=pg_database,
            destination_action=USE_EXISTING_DATASET,
            existing_db_table_name="missing_dataset",
        )
