"""Migration script wrapper"""

import logging
from copy import deepcopy
from pathlib import Path
from typing import Callable, List

import pandas as pd
import requests
from aind_data_access_api.document_db import MetadataDbClient

from aind_data_migration_utils.utils import hash_records, setup_logger

ALWAYS_KEEP_FIELDS = ["name", "location"]


def _upgrades_cleanly(record: dict) -> bool:
    """Whether aind-metadata-upgrader can turn this v1 record into a valid v2 record.

    The record is copied first because the upgrader mutates what it is given.

    Parameters
    ----------
    record : dict
        A v1 metadata record.

    Returns
    -------
    bool
        True if the upgrade succeeds.
    """
    from aind_metadata_upgrader.upgrade import Upgrade

    try:
        Upgrade(deepcopy(record))
        return True
    except Exception:
        return False


class Migrator:
    """Migrator class"""

    def __init__(
        self,
        query: dict = None,
        migration_callback: Callable = None,
        files: List[str] = [],
        prod: bool = True,
        test_mode: bool = False,
        path=".",
        id_list: List[str] = None,
        id_batch_size: int = 100,
        version: str = "v1",
        check_downstream_upgrade: bool = True,
    ):
        """Set up a migration script

        Parameters
        ----------
        query: dict, optional
            MongoDB query to filter the records to migrate. Cannot be used with id_list.
        migration_callback : Callable
            Function that takes a metadata core file dict and returns the modified dict
        files : List[str], optional
            List of metadata files to include in the migration, by default all files
        prod : bool, optional
            Whether to run in the production docdb, by default True
        test_mode : bool, optional
            When True, process only the first matched record. Useful for verifying a migration
            before running it over all records. Default is False.
        path : str, optional
            Path to subfolder where output files will be stored, by default "."
        id_list : List[str], optional
            List of record IDs to migrate. Cannot be used with query.
        id_batch_size : int, optional
            Batch size for processing id_list. Only relevant if id_list is provided. Default is 100.
            Records are retrieved in batches to avoid URL length limits.
        version : str, optional
            Which DocDB API version (database) to target, "v1" or "v2". Default is "v1".
            These are separate databases with separate records and different _ids: v1 holds
            legacy (aind-data-schema <2.0) records, which are synced into v2 by
            aind-metadata-upgrader, while records created after the v2 transition exist only
            in v2. See the README for guidance on choosing.
        check_downstream_upgrade : bool, optional
            For v1 migrations, refuse to write any record that this migration turns from
            upgradable into non-upgradable. Default True. A v1 record that cannot be
            upgraded has no v2 counterpart, so it disappears from everything that reads v2.
            Records that already failed to upgrade before the migration are untouched by
            this check, so a partial projection or pre-existing breakage will not block a
            migration. Ignored when version is "v2".
        """

        # Validate that query and id_list are not both provided
        if query is not None and id_list is not None:
            raise ValueError("Cannot provide both 'query' and 'id_list' parameters. Use one or the other.")

        if query is None and id_list is None:
            raise ValueError("Must provide either 'query' or 'id_list' parameter.")

        if migration_callback is None:
            raise ValueError("'migration_callback' parameter is required.")

        self.output_dir = Path(path)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir = self.output_dir / "logs"
        setup_logger(self.log_dir)

        self.test_mode = test_mode

        self.prod = prod

        self.query = query
        self.id_list = id_list
        self.id_batch_size = id_batch_size
        self.migration_callback = migration_callback

        self.files = files

        self.dry_run_complete = False

        self.original_records = []
        self.results = []

        # Only v1 records are upgraded into v2, so the check is meaningless for v2
        self.check_downstream_upgrade = check_downstream_upgrade and version == "v1"
        if self.check_downstream_upgrade:
            try:
                import aind_metadata_upgrader  # noqa: F401
            except ImportError as e:  # pragma: no cover
                raise ImportError(
                    "check_downstream_upgrade requires aind-metadata-upgrader. Install it, "
                    "or pass check_downstream_upgrade=False to write records without "
                    "verifying that they still upgrade into v2."
                ) from e

        # Initialize the client
        self.version = version
        self._check_and_establish_client()

    def _check_and_establish_client(self):
        """Check and establish database client connection if needed"""
        # Test existing connection with a simple query, recreate if it fails
        if hasattr(self, "client") and self.client is not None:
            try:
                self.client.retrieve_docdb_records(filter_query={"_id": "test"}, limit=1)
                return  # Connection is good
            except requests.exceptions.RequestException:
                pass  # Connection failed, will recreate below

        # Create new client connection
        self.client = MetadataDbClient(
            host=("api.allenneuraldynamics.org" if self.prod else "api.allenneuraldynamics-test.org"),
            version=self.version,
        )

    def run(self, full_run: bool = False):
        """Run the migration"""

        self._setup()
        self.full_run = full_run

        if full_run:
            self.dry_run_complete = self._read_dry_file()

            if not self.dry_run_complete:
                logging.error("Dry run not completed. Cannot proceed with full run.")
                raise ValueError("Full run requested but dry run has not been completed.")
            logging.info(f"Confirmed dry run is complete by comparing hash file: {self.dry_run_complete}")

        if self.query is not None:
            logging.info(f"Starting migration with query: {self.query}")
        else:
            logging.info(f"Starting migration with {len(self.id_list)} record IDs")
        logging.info(f"This is a {'full' if full_run else 'dry'} run.")
        logging.info(f"Pushing migration to {self.client.host}")

        self._migrate()
        self._upsert()
        self._teardown()

    def revert(self):
        """Revert a migration"""

        if not self.original_records:
            raise ValueError("No original records to revert to.")

        # Ensure client connection is active
        self._check_and_establish_client()

        for record in self.original_records:
            logging.info(f"Reverting record {record['name']}")

            self.client.upsert_one_docdb_record(record)

    def _setup(self):
        """Setup the migration"""

        # Ensure client connection is active
        self._check_and_establish_client()

        if self.files:
            projection = {file: 1 for file in self.files}
            for field in ALWAYS_KEEP_FIELDS:
                projection[field] = 1
        else:
            projection = None

        if self.id_list is not None:
            # Process IDs in batches to avoid URL length limits
            self.original_records = []
            id_list_to_process = self.id_list[:1] if self.test_mode else self.id_list
            total_ids = len(id_list_to_process)

            # Process in batches
            for batch_start in range(0, total_ids, self.id_batch_size):
                batch_end = min(batch_start + self.id_batch_size, total_ids)
                batch_ids = id_list_to_process[batch_start:batch_end]

                logging.info(f"Getting records in id_list, fetching {batch_start + 1}:{batch_end} of {total_ids}")

                query = {"_id": {"$in": batch_ids}}
                records = self.client.retrieve_docdb_records(
                    filter_query=query,
                    projection=projection,
                    limit=len(batch_ids),
                )
                if records:
                    self.original_records.extend(records)
        else:
            self.original_records = self.client.retrieve_docdb_records(
                filter_query=self.query,
                projection=projection,
                limit=1 if self.test_mode else 0,
            )

        logging.info(f"Retrieved {len(self.original_records)} records")

    def _migrate(self):
        """Migrate the data"""

        self.migrated_records = []

        for record in self.original_records:
            # Snapshot before the callback runs: callbacks routinely mutate the record
            # in place and return it, so afterwards there is no "before" left to compare.
            before = deepcopy(record) if self.check_downstream_upgrade else None

            try:
                migrated = self.migration_callback(record)
            except Exception as e:
                logging.error(f"Error migrating record {record['name']}: {e}")
                self.results.append(
                    {
                        "name": record["name"],
                        "status": "failed",
                        "notes": str(e),
                    }
                )
                continue

            if self.check_downstream_upgrade and not self._downstream_upgrade_ok(before, migrated):
                continue

            self.migrated_records.append(migrated)

    def _downstream_upgrade_ok(self, before: dict, after: dict) -> bool:
        """Whether this migration left the record able to upgrade into v2.

        Only a before/after regression is reported. A record that already failed to
        upgrade is passed through untouched, because that failure predates this
        migration and because records fetched with a partial projection often cannot
        upgrade in isolation.

        Parameters
        ----------
        before : dict
            The record as retrieved, before the migration callback ran.
        after : dict
            The record the migration callback returned.

        Returns
        -------
        bool
            True if the record may be written.
        """
        if _upgrades_cleanly(after):
            return True
        if not _upgrades_cleanly(before):
            return True

        name = after.get("name", after.get("_id"))
        note = "Migration would break the v1 to v2 upgrade for this record; not written."
        logging.error(f"{name}: {note}")
        self.results.append(
            {
                "name": name,
                "status": "failed",
                "notes": note,
            }
        )
        return False

    def _upsert(self):
        """Upsert the data"""

        # Ensure client connection is active before upserting
        if self.full_run:
            self._check_and_establish_client()

        for record in self.migrated_records:

            if self.full_run:
                response = self.client.upsert_one_docdb_record(record)

                if response.status_code == 200:
                    logging.info(f"Record {record['name']} migrated successfully")
                    self.results.append(
                        {
                            "name": record["name"],
                            "status": "success",
                            "notes": "",
                        }
                    )
                else:
                    logging.info(f"Record {record['name']} upsert error: {response.text}")
                    self.results.append(
                        {
                            "name": record["name"],
                            "status": "failed",
                            "notes": response.text,
                        }
                    )
            else:
                logging.info(f"Dry run: Record {record['name']} would be migrated")
                self.results.append(
                    {
                        "name": record["name"],
                        "status": "dry_run",
                        "notes": "",
                    }
                )

    def _teardown(self):  # pragma: no cover
        """Teardown the migration"""

        if self.full_run:
            logging.info(
                f"Migration succeeded for {len([r for r in self.results if r['status'] == 'success'])} records"
            )
            logging.info(f"Migration failed for {len([r for r in self.results if r['status'] == 'failed'])} records")
        else:
            logging.info("Dry run complete.")
            self.dry_run_complete = True
            self._write_dry_file()

        df = pd.DataFrame(self.results)
        df.to_csv(self.output_dir / "results.csv", index=False)

        logging.info(f"Migration complete. Results saved to {self.output_dir}")

    def _dry_file_path(self):
        """Get the path to the dry run file"""
        return self.output_dir / "dry_run_hash.txt"

    def _hash(self):
        """Hash the records"""
        return hash_records(self.original_records)

    def _read_dry_file(self):
        """Read the dry run file to check if the dry run has been completed"""
        dry_file = self._dry_file_path()
        logging.info(f"Reading dry run file {dry_file}")

        if not dry_file.exists():
            logging.info(f"Dry run file {dry_file} does not exist.")
            return False

        with open(dry_file, "r") as f:
            hash_lines = f.read().strip().split("\n")

        current_hash = self._hash()
        logging.info(f"Hash data read from dry run file: {hash_lines}")
        logging.info(f"Hash data for current run: {current_hash}")
        return current_hash in hash_lines

    def _write_dry_file(self):
        """Write a hashed file indicating that the dry run has been completed"""
        dry_file = self._dry_file_path()

        hash_data = self._hash()

        with open(dry_file, "a") as f:
            f.write(str(hash_data) + "\n")
        logging.info(f"Hash data for dry run appended to {dry_file}")
