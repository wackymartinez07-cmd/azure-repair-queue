"""Run-owned queues, fleet ledger, and target configurations."""
import json

from azure.core import MatchConditions
from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from azure.data.tables import UpdateMode
from azure.storage.blob import BlobLeaseClient
from sandbox import check, poll, storage

from src.model import canonical


class Fleet:
    def __init__(self):
        self.blobs = storage("blob").get_container_client("configs")
        queues = storage("queue")
        self.repairs = queues.get_queue_client("repairs")
        self.poison = queues.get_queue_client("poison")
        self.tables = storage("table")
        self.table = self.tables.get_table_client("Fleet")

    def prepare(self):
        try:
            self.blobs.create_container()
        except ResourceExistsError:
            pass
        for queue in (self.repairs, self.poison):
            try:
                queue.create_queue()
            except ResourceExistsError:
                pass
        self.tables.create_table_if_not_exists("Fleet")

    def initial_target(self, target, revision):
        self.blob(target).upload_blob(canonical({"revision": revision, "job_id": "", "writes": 0}), overwrite=False)

    def blob(self, target):
        return self.blobs.get_blob_client(target)

    def read_blob(self, target):
        return json.loads(self.blob(target).download_blob().readall())

    def row(self, partition, row):
        return self.table.get_entity(partition_key=partition, row_key=row)

    def create(self, entry):
        try:
            self.table.create_entity(entry)
            return True
        except ResourceExistsError:
            return False

    def change(self, entity, **fields):
        update = {"PartitionKey": entity["PartitionKey"], "RowKey": entity["RowKey"], **fields}
        self.table.update_entity(update, mode=UpdateMode.MERGE, etag=entity.metadata["etag"],
                                 match_condition=MatchConditions.IfNotModified)
        return self.row(entity["PartitionKey"], entity["RowKey"])

    def submit(self, content):
        return self.repairs.send_message(content)

    def clear_owned(self):
        # A killed worker may still own a lease; the container and every blob are run-owned.
        try:
            for item in self.blobs.list_blobs():
                blob = self.blobs.get_blob_client(item.name)
                if blob.get_blob_properties().lease.status == "locked":
                    BlobLeaseClient(blob).break_lease(lease_break_period=0)
            self.blobs.delete_container()
        except ResourceNotFoundError:
            pass
        for queue in (self.repairs, self.poison):
            try:
                queue.delete_queue()
            except ResourceNotFoundError:
                pass
        try:
            self.table.delete_table()
        except ResourceNotFoundError:
            pass

        def absent(read):
            try:
                read()
            except ResourceNotFoundError:
                return True
            return False

        for read in (self.blobs.get_container_properties, self.repairs.get_queue_properties,
                     self.poison.get_queue_properties, self.table.get_table_access_policy):
            poll(lambda: absent(read))

    def counts(self):
        result = {"APPLIED": 0, "CONFLICT": 0, "QUARANTINED": 0}
        for entity in self.table.list_entities():
            state = entity.get("State")
            if state in result:
                result[state] += 1
        return result

    def empty(self):
        check(self.repairs.get_queue_properties().approximate_message_count == 0, "repair queue not empty")
        check(self.poison.get_queue_properties().approximate_message_count == 0, "poison queue not empty")
