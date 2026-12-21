from omniload.core.tablename import prefix_split


class MongoDBDestination:
    # `--dest-table` takes `database.collection`, like the source table. The
    # remainder after the first dot stays opaque, so collections may contain dots.
    table_capability = prefix_split(
        "mongodb", ("database", "collection"), min_components=1
    )
    # The destination name selects the database as well as the collection, so a
    # defaulted name could overwrite the source itself on the same server.
    requires_explicit_table = True

    def dlt_dest(self, uri: str, **kwargs):
        from omniload.source.mongodb.adapter import mongodb_insert

        dest_table = kwargs.get("dest_table")
        database = (
            self.table_capability.parse(dest_table).schema if dest_table else None
        )

        return mongodb_insert(uri, database=database)

    def dlt_run_params(self, uri: str, table: str, **kwargs) -> dict:
        parsed_table = self.table_capability.parse(table)
        return {
            "table_name": parsed_table.table,
        }

    def replaces_by_primary_key(self) -> bool:
        """Return ``True``: a merge replaces the documents with the same primary key."""
        return True

    def post_load(self):
        pass
