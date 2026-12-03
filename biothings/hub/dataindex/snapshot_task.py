from biothings.hub.dataindex.snapshot_repo import Repository
from biothings.hub.dataindex.snapshot_lifecycle import repository_operation


class Snapshot:
    def __init__(self, client, repository, snapshot):
        # Corresponds to HTTP operations on
        # /_snapshot/<repository>/<snapshot>

        self.client = client
        self.repository = Repository(client, repository)
        self.name = snapshot

    def exists(self):
        if self.repository.exists():
            return bool(
                self.client.snapshot.get(
                    repository=self.repository.name,
                    snapshot=self.name,
                    ignore_unavailable=True,
                )["snapshots"]
            )
        return False

    def create(self, indices):
        with repository_operation():
            self.client.snapshot.create(
                repository=self.repository.name,
                snapshot=self.name,
                body={
                    "indices": indices,
                    "include_global_state": False,
                },
            )

    def state(self):
        info = self.info()
        if info:
            return info["state"]
        return "MISSING" if self.repository.exists() else "N/A"

    def info(self):
        """Return the currently registered snapshot's identity and contents."""
        if self.repository.exists():
            snapshots = self.client.snapshot.get(
                repository=self.repository.name,
                snapshot=self.name,
                ignore_unavailable=True,
            )["snapshots"]

            if snapshots:  # [{...}]
                return snapshots[0]
        return None

    def delete(self):
        with repository_operation():
            self.client.snapshot.delete(repository=self.repository.name, snapshot=self.name)

    def __str__(self):
        return f"<Snapshot {self.state()} name='{self.name}' repository={self.repository}>"


def test_01():
    from elasticsearch import Elasticsearch

    client = Elasticsearch()
    snapshot = Snapshot(client, "mynews", "mynews_202012280220_vsdevjdk")
    print(snapshot)


def test_02():
    from elasticsearch import Elasticsearch

    client = Elasticsearch()
    snapshot = Snapshot(client, "mynews", "____________________________")
    print(snapshot)


if __name__ == "__main__":
    test_02()
