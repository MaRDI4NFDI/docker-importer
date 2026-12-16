import os
import requests
import sqlalchemy as db
import threading
import time

from mardiclient import MardiClient
from wikibaseintegrator.models import Claim, Claims, Qualifiers, Reference, Sitelinks
from wikibaseintegrator.wbi_config import config as wbi_config
from wikibaseintegrator.wbi_enums import ActionIfExists
from wikibaseintegrator.datatypes import (
    URL,
    CommonsMedia,
    ExternalID,
    Form,
    GeoShape,
    GlobeCoordinate,
    Item,
    Lexeme,
    Math,
    MonolingualText,
    MusicalNotation,
    Property,
    Quantity,
    Sense,
    String,
    TabularData,
    Time,
)

from wikibaseintegrator.wbi_exceptions import (
    ModificationFailed,
    MissingEntityException,
    NonExistentEntityError,
)

from mardi_importer.logger.logging_utils import get_logger_safe
from wikibaseintegrator.wbi_login import LoginError

WIKIDATA_API_URL = "https://www.wikidata.org/w/api.php"
WIKIDATA_INSTANCE_OF = "P31"
WIKIDATA_HUMAN = "Q5"


class WikidataImporter:
    _instance = None
    _initialized = False

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, languages=["en", "de", "mul"]) -> None:
        if self._initialized:
            return

        # Initialize logger inside runtime context so Prefect can capture it.
        self.log = get_logger_safe(__name__)
        self.languages = languages

        mediawiki_api_url = (os.environ.get("MEDIAWIKI_API_URL"),)
        self.wikibase_scheme = os.environ.get("WIKIBASE_SCHEME")
        self.wikibase_host = os.environ.get("WIKIBASE_HOST")

        self.log.debug(
            f"Creating MardiClient instance using MEDIAWIKI_API_URL={mediawiki_api_url} "
        )

        self.api = MardiClient(
            user=os.environ.get("WIKIDATA_USER"),
            password=os.environ.get("WIKIDATA_PASS"),
            mediawiki_api_url=os.environ.get("MEDIAWIKI_API_URL"),
            sparql_endpoint_url=os.environ.get("SPARQL_ENDPOINT_URL"),
            wikibase_url=os.environ.get("WIKIBASE_URL"),
            importer_api_url=os.environ.get("IMPORTER_API_URL"),
            user_agent=os.environ.get("IMPORTER_MW_AGENT")
        )

        if self.api.login is None:
            user = os.environ.get("WIKIDATA_USER")
            self.log.error(f"Authentication failed when creating MardiClient (user '{user}')")
            raise LoginError("Authentication failed (using WIKIDATA_USER)")

        self.setup()
        WikidataImporter._initialized = True

    def setup(self) -> None:
        """Initialize database connections and Wikidata-specific configurations."""
        self.engine = self._create_engine()
        self.mw_engine = self._create_engine(mediawiki=True)
        self.create_db_table()

        # local id of properties for linking to wikidata PID/QID
        self.wikidata_PID = self._init_wikidata_PID()
        self.wikidata_QID = self._init_wikidata_QID()

        self.excluded_properties = [
            "P1151",
            "P1855",
            "P2139",
            "P2302",
            "P2559",
            "P2875",
            "P3254",
            "P3709",
            "P3713",
            "P3734",
            "P6104",
            "P6685",
            "P8093",
            "P8979",
            "P12861",
        ]

        self.excluded_datatypes = [
            "wikibase-lexeme",
            "wikibase-sense",
            "wikibase-form",
            "entity-schema",
        ]

    def _create_engine(self, mediawiki=False):
        """
        Creates SQLalchemy engine

        Returns:
            SQLalchemy engine
        """
        if self.setup:
            db_user = os.environ["IMPORTER_DB_USER"]
            db_pass = os.environ["IMPORTER_DB_PASSWORD"]
            db_name = os.environ["DB_NAME"]
            if mediawiki:
                db_name = "my_wiki"
            db_host = os.environ["DB_HOST"]

            self.log.debug(f"Creating mariadb connection to: {db_host}")

            return db.create_engine(
                url="mariadb+mariadbconnector://{0}:{1}@{2}/{3}".format(
                    db_user, db_pass, db_host, db_name
                ),
                pool_pre_ping=True,
                pool_recycle=1800,
            )

    def create_id_list_from_file(self, file):
        """Function for creating a list of ids
        from a while where each id is in a new line

        Args:
            file: path to file

        Returns: list of ids
        """
        id_list = []
        with open(file, "r") as file:
            for line in file:
                id_list.append(line.strip())
        return id_list

    def create_db_table(self):
        """
        Check if db table for id mapping is there; if not, create.

        Args:
            None

        Returns:
            None
        """
        if self.engine:
            with self.engine.connect() as connection:
                metadata = db.MetaData()
                if not db.inspect(self.engine).has_table("items"):
                    items_table = db.Table(
                        "items",
                        metadata,
                        db.Column(
                            "id", db.Integer, primary_key=True, autoincrement=True
                        ),
                        db.Column(
                            "wikidata_id", db.Integer, nullable=False, index=True
                        ),
                        db.Column("local_id", db.Integer, nullable=False, index=True),
                        db.Column("has_all_claims", db.Boolean(), nullable=False),
                    )
                    metadata.create_all(self.engine)
                if not db.inspect(self.engine).has_table("properties"):
                    properties_table = db.Table(
                        "properties",
                        metadata,
                        db.Column(
                            "id", db.Integer, primary_key=True, autoincrement=True
                        ),
                        db.Column(
                            "wikidata_id", db.Integer, nullable=False, index=True
                        ),
                        db.Column("local_id", db.Integer, nullable=False, index=True),
                        db.Column("has_all_claims", db.Boolean(), nullable=False),
                    )
                    metadata.create_all(self.engine)

    def insert_id_in_db(self, wikidata_id, local_id, has_all_claims):
        """
        Insert wikidata_id, local_id and has_all_claims into mapping table.

        Args:
            wikidata_id: Wikidata id
            local_id: local Wikibase id
            has_all_claims: Boolean indicating whether the entity has been
                imported with all claims or no claims (i.e. no recurse)

        Returns:
            None
        """
        metadata = db.MetaData()

        table_name = "items"
        if wikidata_id.startswith("P"):
            table_name = "properties"

        table = db.Table(table_name, metadata, autoload_with=self.engine)

        ins = table.insert().values(
            wikidata_id=wikidata_id[1:],
            local_id=local_id[1:],
            has_all_claims=has_all_claims,
        )

        with self.engine.connect() as connection:
            connection.execute(ins)
            connection.commit()

    def delete_id_from_db(self, wikidata_id):
        """Remove the mapping row for wikidata_id from items/properties."""
        metadata = db.MetaData()
        table_name = "properties" if wikidata_id.startswith("P") else "items"
        table = db.Table(table_name, metadata, autoload_with=self.engine)
        dele = table.delete().where(table.columns.wikidata_id == wikidata_id[1:])
        with self.engine.connect() as connection:
            connection.execute(dele)
            connection.commit()

    def _entity_exists_in_portal(self, local_id):
        """True if local_id currently exists in the wikibase, False if deleted.

        Returns False only when the wikibase definitively reports the entity as
        gone. Any other error (network, API) propagates rather than being
        guessed at, so a transient failure never causes a valid mapping to be
        deleted.
        """
        entity_api = self.api.item if local_id.startswith("Q") else self.api.property
        try:
            entity_api.get(entity_id=local_id)
            return True
        except (MissingEntityException, NonExistentEntityError):
            return False

    def resolve_local_id(self, wikidata_id):
        """Like query('local_id', ...), but never returns a dead mapping.

        If the mapping table has a local_id for wikidata_id but that entity no
        longer exists in the portal (deleted there without clearing the row),
        the stale row is removed and None is returned so the caller re-imports
        and writes a fresh mapping.
        """
        local_id = self.query("local_id", wikidata_id)
        if not local_id:
            return None
        if self._entity_exists_in_portal(local_id):
            return local_id
        self.log.warning(
            f"Mapping for {wikidata_id} -> {local_id} is stale "
            f"(entity no longer in portal). Removing row and re-importing."
        )
        self.delete_id_from_db(wikidata_id)
        return None

    def update_has_all_claims(self, wikidata_id):
        """
        Set the has_all_claims property in the wb_id_mapping table
        to True for the given wikidata_id.

        Args:
            wikidata_id: Wikidata id to be updated.

        Returns:
            None
        """
        metadata = db.MetaData()

        table_name = "items"
        if wikidata_id.startswith("P"):
            table_name = "properties"

        table = db.Table(table_name, metadata, autoload_with=self.engine)

        ins = (
            table.update()
            .values(has_all_claims=True)
            .where(table.c.wikidata_id == wikidata_id[1:])
        )

        with self.engine.connect() as connection:
            connection.execute(ins)
            connection.commit()

    def _init_wikidata_PID(self):
        """
        Searches the wikidata PID property ID to link
        properties to its ID in wikidata. When not found,
        it creates the property.

        Returns
            wikidata_PID (str): wikidata PID property ID
        """
        prop = self.api.property.new()
        prop.labels.set(language="en", value="Wikidata PID")
        prop.descriptions.set(
            language="en",
            value="Identifier in Wikidata of the corresponding properties",
        )
        prop.datatype = "external-id"

        wikidata_PID = prop.exists()
        return wikidata_PID or prop.write(login=self.api.login, as_new=True).id

    def _init_wikidata_QID(self):
        """
        Searches the wikidata QID property ID to link
        items to its ID in wikidata. When not found,
        it creates the property.

        Returns
            wikidata_QID (str): wikidata QID property ID
        """
        prop = self.api.property.new()
        prop.labels.set(language="en", value="Wikidata QID")
        prop.descriptions.set(language="en", value="Corresponding QID in Wikidata")
        prop.datatype = "external-id"
        wikidata_QID = prop.exists()
        return wikidata_QID or prop.write(login=self.api.login, as_new=True).id

    def import_entities(self, id_list=None, filename="", recurse=True):
        """Function for importing entities from wikidata
        into the local instance.

        It can accept a single id, a list of ids or a file containing
        a the ids to be imported.

        Args:
            id_list: Single string or list of strings of wikidata
                entity ids. Lexemes not supported.
            filename: Filename containing list of entities to be
                imported.
            recurse: Whether to import claims for the entities in
                id_list

        Returns:
            Imported entities (Dict): Dictionary containing the local ids of
            all the imported entities.
        """
        imported_entities = {}
        if filename:
            id_list = self.create_id_list_from_file(filename)
        if isinstance(id_list, str):
            id_list = [id_list]

        self.log.debug(f"Start importing Wikidata entities using {WIKIDATA_API_URL}")

        for wikidata_id in id_list:
            if wikidata_id.startswith("L"):
                self.log.warning(
                    f"Warning: Lexemes not supported. Lexeme {wikidata_id} was not imported"
                )
                continue

            self.log.debug(f"importing entity {wikidata_id}")

            has_all_claims = self.query("has_all_claims", wikidata_id)
            if not has_all_claims:
                self.log.debug("has_all_claims is False")
                # API call
                entity = self._get_wikidata_information(wikidata_id, recurse)

                if not entity:
                    self.log.debug(
                        f"No labels for entity with id {wikidata_id}, skipping"
                    )
                    continue

                if (
                    entity.type == "property"
                    and entity.datatype.value in self.excluded_datatypes
                ):
                    self.log.debug(f"Warning: Lexemes not supported. Property skipped")
                    continue

                # Check if there is an internal ID redirection in Wikidata
                if wikidata_id != entity.id:
                    wikidata_id = entity.id
                    has_all_claims = self.query("has_all_claims", wikidata_id)
                    if has_all_claims:
                        imported_entities[wikidata_id] = self.query(
                            "local_id", wikidata_id
                        )
                        continue

                # Check before the Wikidata IDs in the claims become local IDs
                is_human = self._is_human(entity)

                if recurse:
                    self._convert_claim_ids(entity)

                entity = self._add_wikidata_ID_claim(entity, wikidata_id)

                local_id = entity.exists()
                if not local_id:
                    local_id = self.resolve_local_id(wikidata_id)

                if local_id:
                    self.log.debug(
                        f"Found local id {local_id} for wikidata id {wikidata_id}. Updating..."
                    )
                    # Update existing entity
                    if entity.type == "item":
                        local_entity = self.api.item.get(entity_id=local_id)
                    elif entity.type == "property":
                        local_entity = self.api.property.get(entity_id=local_id)
                    # replace descriptions
                    local_entity.descriptions = entity.descriptions
                    # add new claims if they are different from old claims
                    local_entity.claims.add(
                        entity.claims,
                        ActionIfExists.APPEND_OR_REPLACE,
                    )
                    if is_human:
                        self._add_person_profile_claim(local_entity)
                    local_entity.write(login=self.api.login)
                    if self.query("local_id", wikidata_id) and recurse:
                        self.update_has_all_claims(wikidata_id)
                    else:
                        self.insert_id_in_db(
                            wikidata_id, local_id, has_all_claims=recurse
                        )
                else:
                    self.log.debug(
                        f"No local id found. Creating item for wikidata id {wikidata_id} with data: {entity}"
                    )
                    # Create entity
                    if is_human:
                        self._add_person_profile_claim(entity)
                    try:
                        local_id = entity.write(login=self.api.login, as_new=True).id
                    except ModificationFailed as e:
                        self.log.error(
                            f"Creating item for wikidata id {wikidata_id} failed! Returned local_id: {local_id}"
                        )

                    self.log.debug(
                        f"Inserting new item with id {local_id} for wikidata id {wikidata_id} into database"
                    )
                    self.insert_id_in_db(wikidata_id, local_id, has_all_claims=recurse)

            if has_all_claims:
                imported_entities[wikidata_id] = self.query("local_id", wikidata_id)
            else:
                imported_entities[wikidata_id] = local_id

        self.log.debug(f"Done importing Wikidata entities")

        if len(imported_entities) == 1:
            return list(imported_entities.values())[0]
        return imported_entities

    def overwrite_entity(self, wikidata_id, local_id):
        """Function for completing an already existing local entity
        with its statements from wikidata.

        Args:
            wikidata_id: Wikidata entity ID to be imported.
            local_id: Local id of the existing entity that needs to
                be completed with further statements.

        Returns:
            local_id: Local entity ID
        """
        if wikidata_id.startswith("L"):
            self.log.warning(
                f"Warning: Lexemes not supported. Lexeme {wikidata_id} was not imported"
            )

        self.log.debug(f"Overwriting entity {local_id}")

        has_all_claims = self.query("has_all_claims", wikidata_id)
        if has_all_claims:
            return self.query("local_id", wikidata_id)
        else:
            # API call
            entity = self._get_wikidata_information(wikidata_id, recurse=True)

            if entity:
                # Check if there is an entity ID redirection in Wikidata
                if wikidata_id != entity.id:
                    wikidata_id = entity.id
                    has_all_claims = self.query("has_all_claims", wikidata_id)
                    if has_all_claims:
                        return self.query("local_id", wikidata_id)

                self._convert_claim_ids(entity)
                entity = self._add_wikidata_ID_claim(entity, wikidata_id)

                # Retrieve existing entity
                if entity.type == "item":
                    local_entity = self.api.item.get(entity_id=local_id)
                elif entity.type == "property":
                    local_entity = self.api.property.get(entity_id=local_id)
                # replace descriptions
                local_entity.descriptions = entity.descriptions
                # add new claims if they are different from old claims
                local_entity.claims.add(
                    entity.claims,
                    ActionIfExists.APPEND_OR_REPLACE,
                )
                local_entity.write(login=self.api.login)
                if self.query("local_id", wikidata_id):
                    self.update_has_all_claims(wikidata_id)
                else:
                    self.insert_id_in_db(wikidata_id, local_id, has_all_claims=True)

            return local_id

    def update_entities(self, id_list, label=False, description=False, timeout=86400):
        """Synchronise local MaRDI entities with their current Wikidata state.

        For each Wikidata ID in ``id_list``, fetches the latest data from
        Wikidata and merges all claims into the corresponding local entity.
        If no local entity exists yet, the entity is imported from scratch via
        :meth:`import_entities`.  Lexeme IDs (``L``-prefixed) are skipped.

        The write step is retried up to three times (30 s apart) on
        :class:`~wikibaseintegrator.wbi_exceptions.ModificationFailed` before
        re-raising.

        Args:
            id_list (str | list[str]): Single Wikidata ID or list of Wikidata
                IDs (``Q``- or ``P``-prefixed) to update.
            label (bool): Reserved for future use; currently unused.
            description (bool): Reserved for future use; currently unused.
            timeout (int): Timeout in seconds. Defaults to 24 hours (86400s)

        Returns:
            str | dict[str, str]: The local MaRDI ID when ``id_list`` contains
            exactly one entry; otherwise a mapping of
            ``{wikidata_id: local_mardi_id}`` for every successfully updated
            or imported entity.

        Raises:
            ModificationFailed: If writing a local entity fails on all three
                retry attempts.
        """
        updated_entities = {}

        # Ensure id_list is a list
        if isinstance(id_list, str):
            id_list = [id_list]

        for wikidata_id in id_list:
            # Skip Lexeme IDs
            if wikidata_id.startswith("L"):
                self.log.warning(
                    f"Warning: Lexemes not supported. Lexeme {wikidata_id} was not imported"
                )
                continue

            self.log.debug(f"Updating local entity from wikidata {wikidata_id}")

            self.log.debug(f"Reading from Wikidata (with {timeout}s timeout)...")

            # Run the Wikidata API call in a daemon thread so the process can
            # exit cleanly if the thread is abandoned. result_holder and
            # exc_holder are single-element lists used to pass the return value
            # or exception back to the main thread after join().
            result_holder = [None]
            exc_holder = [None]

            def _fetch():
                try:
                    result_holder[0] = self._get_wikidata_information(wikidata_id, True)
                except Exception as e:
                    exc_holder[0] = e

            t = threading.Thread(target=_fetch, daemon=True)
            t.start()
            t.join(timeout)

            if t.is_alive():
                self.log.error(
                    f"Timeout while fetching {wikidata_id} from Wikidata — skipping"
                )
                continue

            if exc_holder[0] is not None:
                raise exc_holder[0]

            entity = result_holder[0]

            if not entity:
                self.log.debug(f"No labels for entity with id {wikidata_id}, skipping")
                continue

            if (
                entity.type == "property"
                and entity.datatype.value in self.excluded_datatypes
            ):
                self.log.warning(f"Warning: Lexemes not supported. Property skipped.")
                continue

            self.log.debug("Getting local QID ...")
            mardi_id = self.resolve_local_id(wikidata_id)

            self.log.debug(f"Processing (updating) local item: {mardi_id}")
            if mardi_id:
                mardi_item = self.api.item.get(entity_id=mardi_id)
                entity = self._convert_claim_ids(entity)
                mardi_item.add_claims(entity.claims)
                for attempt in range(3):
                    try:
                        mardi_item = mardi_item.write()
                        break
                    except ModificationFailed:
                        if attempt < 2:
                            self.log.warning(
                                "write() failed for %s (attempt %d/3) — retrying in 30s",
                                wikidata_id, attempt + 1
                            )
                            time.sleep(30)
                        else:
                            raise 
                self.update_has_all_claims(wikidata_id)
                updated_entities[wikidata_id] = mardi_id
            else:
                imported_id = self.import_entities(wikidata_id)
                updated_entities[wikidata_id] = imported_id

        if len(updated_entities) == 1:
            return list(updated_entities.values())[0]
        return updated_entities

    def _import_claim_entities(self, wikidata_id):
        """Function for importing entities that are mentioned
        in claims from wikidata to the local wikibase instance

        Args:
            wikidata_id(str): id of the entity to be imported

        Returns:
            local id or None, if the entity had no labels
        """
        local_id = self.resolve_local_id(wikidata_id)
        if local_id:
            return local_id

        entity = self._get_wikidata_information(wikidata_id)

        if not entity:
            return None

        # Check for unsupported property datatypes
        if (
            entity.type == "property"
            and entity.datatype.value in self.excluded_datatypes
        ):
            return None

        # Handle potential ID redirection
        elif wikidata_id != entity.id:
            wikidata_id = entity.id
            local_id = self.resolve_local_id(wikidata_id)
            if local_id:
                return local_id

        # Check if the entity has been redirected by Wikidata
        # into another entity that has already been imported
        local_id = self.resolve_local_id(entity.id)
        if local_id:
            return local_id

        local_id = entity.exists()
        if local_id:
            new_entity = (
                self.api.item if local_id.startswith("Q") else self.api.property
            ).get(entity_id=local_id)
            new_entity.descriptions = entity.descriptions
            entity = new_entity
            entity = self._add_wikidata_ID_claim(entity, wikidata_id)
            local_id = entity.write(login=self.api.login).id
            as_new = False
        else:
            entity = self._add_wikidata_ID_claim(entity, wikidata_id)
            local_id = entity.write(login=self.api.login, as_new=True).id

        self.insert_id_in_db(wikidata_id, local_id, has_all_claims=False)
        return local_id

    def _get_wikidata_information(self, wikidata_id, recurse=False):
        """Retrieves Wikidata information for a given entity ID.

        Args:
            wikidata_id: Wikidata ID of the desired entity (Q or P prefix)
            recurse: Whether to import claims (defaults to False)

        Returns:
            WikibaseEntity if the entity has labels in desired languages, None otherwise

        Raises:
            ValueError: If wikidata_id format is invalid
        """
        VALID_PREFIXES = {"Q", "P"}

        # Validate ID format
        prefix = wikidata_id[0] if wikidata_id else ""
        if prefix not in VALID_PREFIXES:
            raise ValueError(
                f"Invalid ID format: {wikidata_id}. Must start with Q or P"
            )

        # Get entity
        params = {"entity_id": wikidata_id, "mediawiki_api_url": WIKIDATA_API_URL, "maxlag": 0}
        self.log.debug("Calling Wikidata API: url=%s entity_id=%s", WIKIDATA_API_URL, wikidata_id)
        entity = (self.api.item if prefix == "Q" else self.api.property).get(**params)

        if self.languages != "all":
            # Filter labels for desired languages
            entity.labels.values = {
                lang: value
                for lang, value in entity.labels.values.items()
                if lang in self.languages
            }
            if not entity.labels.values:
                return None

            # Filter descriptions for desired languages
            entity.descriptions.values = {
                lang: value
                for lang, value in entity.descriptions.values.items()
                if lang in self.languages
            }

            # Clear descriptions that match labels (e.g. wdt:P121)
            for lang in self.languages:
                if lang in entity.labels.values and entity.labels.values.get(
                    lang
                ) == entity.descriptions.values.get(lang):
                    entity.descriptions.set(language=lang, value=None)

            # Filter aliases for desired languages
            entity.aliases.aliases = {
                lang: aliases
                for lang, aliases in entity.aliases.aliases.items()
                if lang in self.languages
            }

        # Clear claims and sitelinks as needed
        if not recurse:
            entity.claims = Claims()
        entity.sitelinks = Sitelinks()

        return entity

    def _convert_claim_ids(self, entity):
        """Function for in-place conversion of wikidata
        ids found in claims into local ids

        Args:
            entity

        Returns:
            entity
        """
        entity_names = [
            "wikibase-item",
            "wikibase-property",
        ]
        claims = entity.claims.claims
        new_claims = {}
        # structure of claims: Dict[str,List[Claim]]
        # where str is the property id
        for prop_id, claim_list in claims.items():
            local_claim_list = []
            if prop_id not in self.excluded_properties:
                local_prop_id = self._import_claim_entities(wikidata_id=prop_id)
                if not local_prop_id:
                    self.log.warning("Warning: local id skipped")
                    continue
                for c in claim_list:
                    c_dict = c.get_json()
                    if c_dict["mainsnak"]["datatype"] in entity_names:
                        if "datavalue" in c_dict["mainsnak"]:
                            local_mainsnak_id = self._import_claim_entities(
                                wikidata_id=c_dict["mainsnak"]["datavalue"]["value"][
                                    "id"
                                ],
                            )
                            if not local_mainsnak_id:
                                continue
                            c_dict["mainsnak"]["datavalue"]["value"]["id"] = (
                                local_mainsnak_id
                            )
                            c_dict["mainsnak"]["datavalue"]["value"]["numeric-id"] = (
                                int(local_mainsnak_id[1:])
                            )
                            c_dict["mainsnak"]["property"] = local_prop_id
                            # to avoid problem with missing reference hash
                            if "references" in c_dict:
                                c_dict.pop("references")
                            new_c = Claim().from_json(c_dict)
                            new_c.id = None
                        else:
                            continue
                    elif c_dict["mainsnak"]["datatype"] in self.excluded_datatypes:
                        continue
                    else:
                        self._convert_entity_links(snak=c_dict["mainsnak"])
                        new_c = c
                        new_c.mainsnak.property_number = local_prop_id
                        new_c.id = None
                    # get reference details
                    new_references = self._get_references(c)
                    if new_references:
                        new_c.references.references = new_references
                    # get qualifier details
                    new_qualifiers = self._get_qualifiers(c)
                    new_c.qualifiers = new_qualifiers
                    local_claim_list.append(new_c)
                new_claims[local_prop_id] = local_claim_list
        entity.claims.claims = new_claims
        return entity

    def _get_references(self, claim):
        """Function for creating references from wikidata references
        and in place adding them to the claim

        Args:
            claim: a wikibaseintegrator claim

        Returns:
            List with references, can also be an empty list
        """
        entity_names = [
            "wikibase-item",
            "wikibase-property",
        ]
        # format: List(Reference)
        ref_list = claim.references.references
        if not ref_list:
            return None
        new_ref_list = []
        for ref in ref_list:
            new_snak_dict = {}
            snak_dict = ref.get_json()
            for prop_id, snak_list in snak_dict["snaks"].items():
                new_snak_list = []
                new_prop_id = self._import_claim_entities(
                    wikidata_id=prop_id,
                )
                if not new_prop_id:
                    continue
                for snak in snak_list:
                    if snak["datatype"] in entity_names:
                        if not "datavalue" in snak:
                            continue
                        new_snak_id = self._import_claim_entities(
                            wikidata_id=snak["datavalue"]["value"]["id"],
                        )
                        if not new_snak_id:
                            continue
                        snak["datavalue"]["value"]["id"] = new_snak_id
                        snak["datavalue"]["value"]["numeric-id"] = int(new_snak_id[1:])
                    elif snak["datatype"] in self.excluded_datatypes:
                        continue
                    else:
                        self._convert_entity_links(
                            snak=snak,
                        )
                    snak["property"] = new_prop_id
                    new_snak_list.append(snak)
                new_snak_dict[new_prop_id] = new_snak_list
            complete_new_snak_dict = {}
            complete_new_snak_dict["hash"] = None
            complete_new_snak_dict["snaks"] = new_snak_dict
            complete_new_snak_dict["snaks-order"] = []
            r = Reference()
            new_ref_list.append(r.from_json(json_data=complete_new_snak_dict))
        return new_ref_list

    def _get_qualifiers(self, claim):
        """Function for creating qualifiers from wikidata qualifiers
        and in place adding them to the claim

        Args:
            claim: a wikibaseintegrator claim

        Returns:
            Qualifiers object, can also be an empty object
        """
        entity_names = [
            "wikibase-item",
            "wikibase-property",
        ]
        qual_dict = claim.qualifiers.get_json()
        new_qual_dict = {}
        for qual_id, qual_list in qual_dict.items():
            new_qual_id = self._import_claim_entities(wikidata_id=qual_id)
            if not new_qual_id:
                continue
            new_qual_list = []
            for qual_val in qual_list:
                if qual_val["datatype"] in entity_names:
                    if not "datavalue" in qual_val:
                        continue
                    new_qual_val_id = self._import_claim_entities(
                        wikidata_id=qual_val["datavalue"]["value"]["id"],
                    )
                    if not new_qual_val_id:
                        continue
                    qual_val["datavalue"]["value"]["id"] = new_qual_val_id
                    qual_val["datavalue"]["value"]["numeric-id"] = int(
                        new_qual_val_id[1:]
                    )
                elif qual_val["datatype"] in self.excluded_datatypes:
                    continue
                else:
                    self._convert_entity_links(
                        snak=qual_val,
                    )
                qual_val["property"] = new_qual_id
                new_qual_list.append(qual_val)
            new_qual_dict[new_qual_id] = new_qual_list
        q = Qualifiers()
        qualifiers = q.from_json(json_data=new_qual_dict)
        return qualifiers

    def _convert_entity_links(self, snak):
        """Function for in-place conversion of unit for quantity
        and globe for globecoordinate to a link to the local entity
        instead of a link to the wikidata entity.

        Args:
            snak: a wikibaseintegrator snak

        Returns:
            None
        """
        if "datatype" not in snak or "datavalue" not in snak:
            return
        data = snak["datavalue"]["value"]
        if snak["datatype"] == "quantity":
            if "unit" in data:
                link_string = data["unit"]
                key_string = "unit"
        elif snak["datatype"] == "globe-coordinate":
            # if "globe" in data:
            #    link_string = data["globe"]
            #    key_string = "globe"
            if not data["precision"]:
                data["precision"] = 1 / 3600
            return
        else:
            return
        if "www.wikidata.org/" in link_string:
            uid = link_string.split("/")[-1]
            local_id = self._import_claim_entities(
                wikidata_id=uid,
            )
            data[key_string] = (
                f"{self.wikibase_scheme}://{self.wikibase_host}/entity/{local_id}"
            )

    def _add_wikidata_ID_claim(self, entity, wikidata_id):
        """Function for in-place addition of a claim with the
        property that points to the wikidata id
        to the local entity

        Args:
            entity: WikibaseIntegrator entity whose claims
                    this should be added to
            wikidata_id: wikidata id of the wikidata item
        """
        if wikidata_id.startswith("Q"):
            claim = ExternalID(
                value=wikidata_id,
                prop_nr=self.wikidata_QID,
            )
        elif wikidata_id.startswith("P"):
            claim = ExternalID(
                value=wikidata_id,
                prop_nr=self.wikidata_PID,
            )
        return entity.add_claims(claim)

    def _is_human(self, entity):
        """Check if a Wikidata entity is an instance of human.

        Only works while the claims still contain Wikidata IDs, i.e.
        before _convert_claim_ids is called.

        Args:
            entity: WikibaseIntegrator entity as read from Wikidata

        Returns:
            bool: True if one of its "instance of" values is human
        """
        for claim in entity.claims.get(WIKIDATA_INSTANCE_OF):
            # "unknown value" and "no value" statements have no datavalue
            datavalue = claim.mainsnak.datavalue or {}
            if datavalue.get("value", {}).get("id") == WIKIDATA_HUMAN:
                return True
        return False

    def _add_person_profile_claim(self, entity):
        """Function for in-place addition of the MaRDI person profile
        type, which makes the portal create a profile page.

        An existing profile type is kept, because the portal expects
        exactly one per item.

        Args:
            entity: local WikibaseIntegrator entity
        """
        claim = self.api.get_claim("MaRDI profile type", "MaRDI person profile")
        entity.claims.add(claim, ActionIfExists.KEEP)

    def query(self, parameter, wikidata_id):
        """Query the wb_id_mapping db table for a given parameter.

        The two important parameters are the local_id and whether the
        entity has already been imported with all claims

        Args:
            parameter (str): Either local_id or has_all_claims
            wikidata_id (str): Wikidata ID
        Returns:
            str or boolean: for local_id returns the local ID if it exists,
                otherwise None. For has_all_claims, a boolean is returned.
        """
        metadata = db.MetaData()

        table_name = "items"
        if wikidata_id.startswith("P"):
            table_name = "properties"

        table = db.Table(table_name, metadata, autoload_with=self.engine)

        if parameter in ["local_id", "has_all_claims"]:
            sql = db.select(table.columns[parameter]).where(
                table.columns.wikidata_id == wikidata_id[1:],
            )
            with self.engine.connect() as connection:
                db_result = connection.execute(sql).fetchone()
            if db_result:
                if parameter == "local_id":
                    if wikidata_id.startswith("Q"):
                        return f"Q{db_result[0]}"
                    else:
                        return f"P{db_result[0]}"
                return db_result[0]
