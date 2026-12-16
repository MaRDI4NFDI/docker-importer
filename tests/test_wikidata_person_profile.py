"""Tests for the MaRDI person profile type set by the Wikidata importer."""

import logging
import sys
import unittest
from unittest.mock import Mock, patch

PROFILE_TYPE = "P1460"
PERSON_PROFILE = "Q5976445"
OTHER_PROFILE = "Q5976450"
LOCAL_INSTANCE_OF = "P31"
LOCAL_HUMAN = "Q57162"


def setUpModule():
    """Import the importer against the real WikibaseIntegrator.

    Other test modules leave stubs in sys.modules. They are put back
    afterwards, together with the importer module that was built on them.
    """
    global WikibaseIntegrator, Item, WikibaseSnakType, WikidataImporter

    modules = patch.dict(sys.modules)
    modules.start()
    unittest.addModuleCleanup(modules.stop)
    for name in list(sys.modules):
        if name.startswith(("wikibaseintegrator", "requests", "mardi_importer.wikidata")):
            del sys.modules[name]

    import mardi_importer
    previous = getattr(mardi_importer, "wikidata", None)
    if previous is not None:
        unittest.addModuleCleanup(setattr, mardi_importer, "wikidata", previous)

    from wikibaseintegrator import WikibaseIntegrator
    from wikibaseintegrator.datatypes import Item
    from wikibaseintegrator.wbi_enums import WikibaseSnakType

    from mardi_importer.wikidata.WikidataImporter import WikidataImporter


def new_item(entity_id, instance_of=(), profile=None):
    item = WikibaseIntegrator().item.new(id=entity_id)
    item.labels.set("en", "Test entity")
    for qid in instance_of:
        item.claims.add(Item(prop_nr="P31", value=qid))
    if profile:
        item.claims.add(Item(prop_nr=PROFILE_TYPE, value=profile))
    return item


def values(item, prop_nr):
    return [c.mainsnak.datavalue["value"]["id"] for c in item.claims.get(prop_nr)]


class TestWikidataPersonProfile(unittest.TestCase):
    def setUp(self):
        # Skip __init__, which needs a login and a database
        self.importer = object.__new__(WikidataImporter)
        self.importer.log = logging.getLogger("test_wikidata_person_profile")
        self.importer.log.setLevel(logging.CRITICAL)
        self.importer.excluded_datatypes = []
        self.importer.wikidata_QID = "P12"
        self.importer.api = Mock()
        self.importer.api.get_claim.side_effect = lambda *_: Item(
            prop_nr=PROFILE_TYPE, value=PERSON_PROFILE
        )

    def run_import(self, entity, local_item=None, has_all_claims=False, recurse=True):
        """Import ``entity`` and return the item that was written, or None."""
        written = []

        def write(item, **_):
            written.append(item)
            return Mock(id="Q100")

        def convert(item):
            # As the real conversion does: Wikidata's human gets its local ID
            converted = [Item(prop_nr=LOCAL_INSTANCE_OF, value=LOCAL_HUMAN if v == "Q5" else "Q200")
                         for v in values(item, "P31")]
            item.claims.claims = {LOCAL_INSTANCE_OF: converted}

        def query(parameter, _):
            return has_all_claims if parameter == "has_all_claims" else (local_item and local_item.id)

        self.importer.api.item.get.return_value = local_item
        cls = type(entity)
        with patch.object(cls, "write", write), \
                patch.object(cls, "exists", lambda _: local_item and local_item.id, create=True), \
                patch.object(self.importer, "_get_wikidata_information", return_value=entity) as fetch, \
                patch.object(self.importer, "_convert_claim_ids", side_effect=convert), \
                patch.object(self.importer, "query", side_effect=query), \
                patch.object(self.importer, "resolve_local_id", return_value=None), \
                patch.object(self.importer, "update_has_all_claims"), \
                patch.object(self.importer, "insert_id_in_db"):
            self.importer.import_entities(entity.id, recurse=recurse)
        self.fetch = fetch
        self.assertLessEqual(len(written), 1)
        return written[0] if written else None

    def test_new_human_gets_person_profile(self):
        item = self.run_import(new_item("Q42", ["Q5"]))
        self.assertEqual(values(item, PROFILE_TYPE), [PERSON_PROFILE])
        self.assertEqual(values(item, LOCAL_INSTANCE_OF), [LOCAL_HUMAN])
        self.importer.api.get_claim.assert_called_once_with(
            "MaRDI profile type", "MaRDI person profile"
        )

    def test_human_among_several_instance_of_values(self):
        item = self.run_import(new_item("Q42", ["Q1", "Q5"]))
        self.assertEqual(values(item, PROFILE_TYPE), [PERSON_PROFILE])

    def test_non_human_gets_no_profile(self):
        item = self.run_import(new_item("Q64", ["Q515"]))
        self.assertEqual(values(item, PROFILE_TYPE), [])
        self.importer.api.get_claim.assert_not_called()

    def test_unknown_instance_of_value_is_ignored(self):
        entity = new_item("Q42")
        entity.claims.add(Item(prop_nr="P31", snaktype=WikibaseSnakType.UNKNOWN_VALUE))
        self.assertFalse(self.importer._is_human(entity))

    def test_first_full_import_of_existing_item_adds_profile(self):
        item = self.run_import(new_item("Q42", ["Q5"]), local_item=new_item("Q100"))
        self.assertEqual(item.id, "Q100")
        self.assertEqual(values(item, PROFILE_TYPE), [PERSON_PROFILE])

    def test_existing_profile_is_kept(self):
        for profile in (PERSON_PROFILE, OTHER_PROFILE):
            with self.subTest(profile=profile):
                item = self.run_import(
                    new_item("Q42", ["Q5"]), local_item=new_item("Q100", profile=profile)
                )
                self.assertEqual(values(item, PROFILE_TYPE), [profile])

    def test_fully_imported_item_is_still_skipped(self):
        item = self.run_import(
            new_item("Q42", ["Q5"]), local_item=new_item("Q100"), has_all_claims=True
        )
        self.assertIsNone(item)
        self.fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
