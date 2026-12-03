biothings.hub.commands
===============================

This document will show you all available commands that can be used when you access the Hub shell, and their usages.

.. py:data:: am

This is a instance of type: <class 'biothings.hub.dataplugin.assistant.AssistantManager'>


.. py:data:: api

This is a instance of type: <class 'biothings.hub.api.manager.APIManager'>


.. py:method:: apply(src, *args, **kwargs)

method upload_src in module biothings.hub.dataload.uploader

upload_src(src, *args, **kwargs) method of biothings.hub.dataload.uploader.UploaderManager instance
    Trigger upload for registered resource named 'src'.
    Other args are passed to uploader's load() method



.. py:method:: archive(merge_name)

method archive_merge in module biothings.hub.databuild.builder

archive_merge(merge_name) method of biothings.hub.databuild.builder.BuilderManager instance
    Delete merged collections and associated metadata



.. py:method:: backend(src, method_name, *args, **kwargs)

method call in module biothings.hub.dataload.dumper

call(src, method_name, *args, **kwargs) method of biothings.hub.dataload.dumper.DumperManager instance
    Create a dumper for datasource "src" and call method "method_name" on it,
    with given arguments. Used to create arbitrary calls on a dumper.
    "method_name" within dumper definition must a coroutine.



.. py:method:: backup(folder='.', archive=None)

function backup in module biothings.utils.hub_db

backup(folder='.', archive=None)
    Dump the whole hub_db database in given folder. "archive" can be pass
    to specify the target filename, otherwise, it's randomly generated

    .. note:: this doesn't backup source/merge data, just the internal data
             used by the hub



.. py:data:: bm

This is a instance of type: <class 'biothings.hub.databuild.builder.BuilderManager'>


.. py:method:: build(id)

function <lambda> in module biothings.hub

<lambda> lambda id



.. py:method:: build_config_info()

method build_config_info in module biothings.hub.databuild.builder

build_config_info() method of biothings.hub.databuild.builder.BuilderManager instance



.. py:method:: build_save_mapping(name, mapping=None, dest='build', mode='mapping')

method save_mapping in module biothings.hub.databuild.builder

save_mapping(name, mapping=None, dest='build', mode='mapping') method of biothings.hub.databuild.builder.BuilderManager instance



.. py:method:: builds(id=None, conf_name=None, fields=None, only_archived=False)

method build_info in module biothings.hub.databuild.builder

build_info(id=None, conf_name=None, fields=None, only_archived=False) method of biothings.hub.databuild.builder.BuilderManager instance
    Return build information given an build _id, or all builds
    if _id is None. "fields" can be passed to select which fields
    to return or not (mongo notation for projections), if None
    return everything except:
     - "mapping" (too long)
    If id is None, more are filtered:
     - "sources" and some of "build_config"
    only_archived=True will return archived merges only



.. py:method:: check(src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs)

method dump_src in module biothings.hub.dataload.dumper

dump_src(src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs) method of biothings.hub.dataload.dumper.DumperManager instance



.. py:method:: command(id, *args, **kwargs)

function <lambda> in module biothings.utils.hub

<lambda> lambda id, *args, **kwargs



.. py:method:: commands(id=None, running=None, failed=None)

method command_info in module biothings.utils.hub

command_info(id=None, running=None, failed=None) method of traitlets.traitlets.MetaHasTraits instance



.. py:method:: config()

method show in module biothings.utils.configuration

show() method of biothings.utils.configuration.ConfigurationWrapper instance



.. py:method:: create_api(api_id, es_host, index, doc_type, port, description=None, **kwargs)

method create_api in module biothings.hub.api.manager

create_api(api_id, es_host, index, doc_type, port, description=None, **kwargs) method of biothings.hub.api.manager.APIManager instance



.. py:method:: create_build_conf(name, doc_type, sources, roots=[], builder_class=None, params={}, archived=False)

method create_build_configuration in module biothings.hub.databuild.builder

create_build_configuration(name, doc_type, sources, roots=[], builder_class=None, params={}, archived=False) method of biothings.hub.databuild.builder.BuilderManager instance



.. py:method:: create_release_note(old, new, filename=None, note=None, format='txt')

method create_release_note in module biothings.hub.datarelease.publisher

create_release_note(old, new, filename=None, note=None, format='txt') method of biothings.hub.datarelease.publisher.ReleaseManager instance
    Generate release note files, in TXT and JSON format, containing significant changes
    summary between target collections old and new. Output files
    are stored in a diff folder using generate_folder(old,new).

    'filename' can optionally be specified, though it's not recommended as the publishing pipeline,
    using these files, expects a filenaming convention.

    'note' is an optional free text that can be added to the release note, at the end.

    txt 'format' is the only one supported for now.



.. py:method:: delete_api(api_id)

method delete_api in module biothings.hub.api.manager

delete_api(api_id) method of biothings.hub.api.manager.APIManager instance



.. py:method:: test_api(api_id)

method test_api in module biothings.hub.api.manager

test_api(api_id) method of biothings.hub.api.manager.APIManager instance



.. py:method:: delete_build_conf(name)

method delete_build_configuration in module biothings.hub.databuild.builder

delete_build_configuration(name) method of biothings.hub.databuild.builder.BuilderManager instance



.. py:method:: diff(diff_type, old, new, batch_size=100000, steps=['content', 'mapping', 'reduce', 'post'], mode=None, exclude=['_timestamp'])

method diff in module biothings.hub.databuild.differ

diff(diff_type, old, new, batch_size=100000, steps=['content', 'mapping', 'reduce', 'post'], mode=None, exclude=['_timestamp']) method of biothings.hub.databuild.differ.DifferManager instance
    Run a diff to compare old vs. new collections. using differ algorithm diff_type. Results are stored in
    a diff folder.
    Steps can be passed to choose what to do:
    - count: will count root keys in new collections and stores them as statistics.
    - content: will diff the content between old and new. Results (diff files) format depends on diff_type



.. py:method:: diff_info()

method diff_info in module biothings.hub.databuild.differ

diff_info() method of biothings.hub.databuild.differ.DifferManager instance



.. py:data:: dim

This is a instance of type: <class 'biothings.hub.databuild.differ.DifferManager'>


.. py:data:: dm

This is a instance of type: <class 'biothings.hub.dataload.dumper.DumperManager'>


.. py:method:: download(src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs)

method dump_src in module biothings.hub.dataload.dumper

dump_src(src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs) method of biothings.hub.dataload.dumper.DumperManager instance



.. py:data:: dpm

This is a instance of type: <class 'biothings.hub.dataplugin.manager.DataPluginManager'>


.. py:method:: dump(src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs)

method dump_src in module biothings.hub.dataload.dumper

dump_src(src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs) method of biothings.hub.dataload.dumper.DumperManager instance



.. py:method:: dump_all(force=False, **kwargs)

method dump_all in module biothings.hub.dataload.dumper

dump_all(force=False, **kwargs) method of biothings.hub.dataload.dumper.DumperManager instance
    Run all dumpers, except manual ones



.. py:method:: dump_info()

method dump_info in module biothings.hub.dataload.dumper

dump_info() method of biothings.hub.dataload.dumper.DumperManager instance



.. py:method:: dump_plugin(src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs)

method dump_src in module biothings.hub.dataload.dumper

dump_src(src, force=False, skip_manual=False, schedule=False, check_only=False, **kwargs) method of biothings.hub.dataplugin.manager.DataPluginManager instance



.. py:method:: export_command_documents(filepath)

method export_command_documents in module biothings.hub

export_command_documents(filepath) method of biothings.hub.HubServer instance



.. py:method:: export_plugin(plugin_name, folder=None, what=['dumper', 'uploader', 'mapping'], purge=False)

method export in module biothings.hub.dataplugin.assistant

export(plugin_name, folder=None, what=['dumper', 'uploader', 'mapping'], purge=False) method of biothings.hub.dataplugin.assistant.AssistantManager instance
    Export generated code for a given plugin name, in given folder
    (or use DEFAULT_EXPORT_FOLDER if None). Exported information can be:
    - dumper: dumper class generated from the manifest
    - uploader: uploader class generated from the manifest
    - mapping: mapping generated from inspection or from the manifest
    If "purge" is true, any existing folder/code will be deleted first, otherwise,
    will raise an error if some folder/files already exist.



.. py:method:: expose(endpoint_name, command_name, method, **kwargs)

method add_api_endpoint in module biothings.hub

add_api_endpoint(endpoint_name, command_name, method, **kwargs) method of biothings.hub.HubServer instance
    Add an API endpoint to expose command named "command_name"
    using HTTP method "method". **kwargs are used to specify
    more arguments for EndpointDefinition



.. py:data:: g

This is a instance of type: <class 'dict'>


.. py:method:: get_apis()

method get_apis in module biothings.hub.api.manager

get_apis() method of biothings.hub.api.manager.APIManager instance



.. py:method:: get_release_note(old, new, format='txt', prefix='release_*')

method get_release_note in module biothings.hub.datarelease.publisher

get_release_note(old, new, format='txt', prefix='release_*') method of biothings.hub.datarelease.publisher.ReleaseManager instance



.. py:method:: help(func=None)

method help in module biothings.utils.hub

help(func=None) method of biothings.utils.hub.HubShell instance
    Display help on given function/object or list all available commands



.. py:data:: im

This is a instance of type: <class 'biothings.hub.dataindex.indexer.IndexManager'>


.. py:method:: index(indexer_env, build_name, index_name=None, ids=None, **kwargs)

method index in module biothings.hub.dataindex.indexer

index(indexer_env, build_name, index_name=None, ids=None, **kwargs) method of biothings.hub.dataindex.indexer.IndexManager instance
    Trigger an index creation to index the collection build_name and create an
    index named index_name (or build_name if None). Optional list of IDs can be
    passed to index specific documents.



.. py:method:: index_cleanup(env=None, keep=3, dryrun=True, **filters)

method cleanup in module biothings.hub.dataindex.indexer

cleanup(env=None, keep=3, dryrun=True, **filters) method of biothings.hub.dataindex.indexer.IndexManager instance
    Delete old indices except for the most recent ones.

    Examples:
        >>> index_cleanup()
        >>> index_cleanup("production")
        >>> index_cleanup("local", build_config="demo")
        >>> index_cleanup("local", keep=0)
        >>> index_cleanup(_id="<elasticsearch_index>")



.. py:data:: index_config




.. py:method:: index_info(remote=False)

method index_info in module biothings.hub.dataindex.indexer

index_info(remote=False) method of biothings.hub.dataindex.indexer.IndexManager instance
    Show index manager config with enhanced index information.



.. py:method:: indexes_by_name(index_name=None, limit=10)

method get_indexes_by_name in module biothings.hub.dataindex.indexer

get_indexes_by_name(index_name=None, limit=10) method of biothings.hub.dataindex.indexer.IndexManager instance
    Accept an index_name and return a list of indexes get from all elasticsearch environments

    If index_name is blank, it will be return all indexes.
    limit can be used to specify how many indexes should be return.

    The list of indexes will be like this:
    [
        {
            "index_name": "...",
            "build_version": "...",
            "count": 1000,
            "creation_date": 1653468868933,
            "environment": {
                "name": "env name",
                "host": "localhost:9200",
            }
        },
    ]



.. py:method:: info(src, method_name, *args, **kwargs)

method call in module biothings.hub.dataload.dumper

call(src, method_name, *args, **kwargs) method of biothings.hub.dataload.dumper.DumperManager instance
    Create a dumper for datasource "src" and call method "method_name" on it,
    with given arguments. Used to create arbitrary calls on a dumper.
    "method_name" within dumper definition must a coroutine.



.. py:method:: inspect(data_provider, mode='type', batch_size=10000, limit=None, sample=None, **kwargs)

method inspect in module biothings.hub.datainspect.inspector

inspect(data_provider, mode='type', batch_size=10000, limit=None, sample=None, **kwargs) method of biothings.hub.datainspect.inspector.InspectorManager instance
    Inspect given data provider:
    - backend definition, see bt.hub.dababuild.create_backend for
      supported format), eg "merged_collection" or ("src","clinvar")
    - or callable yielding documents
    Mode:
    - "type": will inspect and report type map found in data (internal/non-standard format)
    - "mapping": will inspect and return a map compatible for later
      ElasticSearch mapping generation (see bt.utils.es.generate_es_mapping)
    - "stats": will inspect and report types + different counts found in
      data, giving a detailed overview of the volumetry of each fields and sub-fields
    - "jsonschema", same as "type" but result is formatted as json-schema standard
    - limit: when set to an integer, will inspect only x documents.
    - sample: combined with limit, for each document, if random.random() <= sample (float),
      the document is inspected. This option allows to inspect only a sample of data.



.. py:method:: install(src_name, version='latest', dry=False, force=False, use_no_downtime_method=True)

method install in module biothings.hub.standalone

install(src_name, version='latest', dry=False, force=False, use_no_downtime_method=True) method of biothings.hub.standalone.AutoHubFeature instance
    Update hub's data up to the given version (default is latest available),
    using full and incremental updates to get up to that given version (if possible).



.. py:data:: ism

This is a instance of type: <class 'biothings.hub.datainspect.inspector.InspectorManager'>


.. py:data:: jm

This is a instance of type: <class 'biothings.utils.manager.JobManager'>


.. py:method:: job_info()

method job_info in module biothings.utils.manager

job_info() method of biothings.utils.manager.JobManager instance



.. py:method:: jsondiff(src, dst, **kwargs)

function make in module biothings.utils.jsondiff

make(src, dst, **kwargs)



.. py:method:: list()

method list_biothings in module biothings.hub.standalone

list_biothings() method of biothings.hub.standalone.AutoHubFeature instance
    Example:
    [{'name': 'mygene.info',
    'url': 'https://biothings-releases.s3-us-west-2.amazonaws.com/mygene.info/versions.json'}]



.. py:data:: loop

This is a instance of type: <class 'asyncio.unix_events._UnixSelectorEventLoop'>


.. py:method:: lsmerge(build_config=None, only_archived=False)

method list_merge in module biothings.hub.databuild.builder

list_merge(build_config=None, only_archived=False) method of biothings.hub.databuild.builder.BuilderManager instance



.. py:method:: merge(build_name, sources=None, target_name=None, **kwargs)

method merge in module biothings.hub.databuild.builder

merge(build_name, sources=None, target_name=None, **kwargs) method of biothings.hub.databuild.builder.BuilderManager instance
    Trigger a merge for build named 'build_name'. Optional list of sources can be
    passed (one single or a list). target_name is the target collection name used
    to store to merge data. If none, each call will generate a unique target_name.



.. py:data:: pending

This is a instance of type: <class 'str'>


.. py:data:: pqueue

This is a instance of type: <class 'concurrent.futures.process.ProcessPoolExecutor'>


.. py:method:: publish(publisher_env, snapshot_or_build_name, *args, **kwargs)

method publish in module biothings.hub.datarelease.publisher

publish(publisher_env, snapshot_or_build_name, *args, **kwargs) method of biothings.hub.datarelease.publisher.ReleaseManager instance



.. py:method:: publish_diff(publisher_env, build_name, previous_build=None, steps=['pre', 'reset', 'upload', 'meta', 'post'])

method publish_diff in module biothings.hub.datarelease.publisher

publish_diff(publisher_env, build_name, previous_build=None, steps=['pre', 'reset', 'upload', 'meta', 'post']) method of biothings.hub.datarelease.publisher.ReleaseManager instance



.. py:method:: publish_snapshot(publisher_env, snapshot, build_name=None, previous_build=None, steps=['pre', 'meta', 'post'])

method publish_snapshot in module biothings.hub.datarelease.publisher

publish_snapshot(publisher_env, snapshot, build_name=None, previous_build=None, steps=['pre', 'meta', 'post']) method of biothings.hub.datarelease.publisher.ReleaseManager instance



.. py:method:: quick_index(datasource_name, doc_type, indexer_env, subsource=None, index_name=None, **kwargs)

method quick_index in module biothings.hub

quick_index(datasource_name, doc_type, indexer_env, subsource=None, index_name=None, **kwargs) method of biothings.hub.HubServer instance
    Intention for datasource developers to quickly create an index to test their datasources.
    Automatically create temporary build config, build collection
    Then call the index method with the temporary build collection's name



.. py:method:: register_url(url)

method register_url in module biothings.hub.dataplugin.assistant

register_url(url) method of biothings.hub.dataplugin.assistant.AssistantManager instance



.. py:method:: release_info(env=None, remote=False)

method release_info in module biothings.hub.datarelease.publisher

release_info(env=None, remote=False) method of biothings.hub.datarelease.publisher.ReleaseManager instance



.. py:method:: report(old_db_col_names, new_db_col_names, report_filename='report.txt', format='txt', detailed=True, max_reported_ids=None, max_randomly_picked=None, mode=None)

method diff_report in module biothings.hub.databuild.differ

diff_report(old_db_col_names, new_db_col_names, report_filename='report.txt', format='txt', detailed=True, max_reported_ids=None, max_randomly_picked=None, mode=None) method of biothings.hub.databuild.differ.DifferManager instance



.. py:method:: reset_backend(src, method_name, *args, **kwargs)

method call in module biothings.hub.dataload.dumper

call(src, method_name, *args, **kwargs) method of biothings.hub.dataload.dumper.DumperManager instance
    Create a dumper for datasource "src" and call method "method_name" on it,
    with given arguments. Used to create arbitrary calls on a dumper.
    "method_name" within dumper definition must a coroutine.



.. py:method:: reset_synced(old, new)

method reset_synced in module biothings.hub.datarelease.publisher

reset_synced(old, new) method of biothings.hub.datarelease.publisher.ReleaseManager instance
    Reset sync flags for diff files produced between "old" and "new" build.
    Once a diff has been applied, diff files are flagged as synced so subsequent diff
    won't be applied twice (for optimization reasons, not to avoid data corruption since
    diff files can be safely applied multiple times).
    In any needs to apply the diff another time, diff files needs to reset.



.. py:method:: resetconf(name=None)

method reset in module biothings.utils.configuration

reset(name=None) method of biothings.utils.configuration.ConfigurationWrapper instance



.. py:method:: restart(force=False, stop=False)

method restart in module biothings.utils.hub

restart(force=False, stop=False) method of biothings.utils.hub.HubShell instance



.. py:method:: restore(archive, drop=False)

function restore in module biothings.utils.hub_db

restore(archive, drop=False)
    Restore database from given archive. If drop is True, then delete existing collections



.. py:data:: rm

This is a instance of type: <class 'biothings.hub.datarelease.publisher.ReleaseManager'>


.. py:method:: rmmerge(merge_name)

method delete_merge in module biothings.hub.databuild.builder

delete_merge(merge_name) method of biothings.hub.databuild.builder.BuilderManager instance
    Delete merged collections and associated metadata



.. py:method:: sch(loop)

function get_schedule in module biothings.hub

get_schedule(loop)
    try to render job in a human-readable way...



.. py:method:: schedule(crontab, func, *args, **kwargs)

method schedule in module biothings.utils.manager

schedule(crontab, func, *args, **kwargs) method of biothings.utils.manager.JobManager instance
    Helper to create a cron job from a callable "func". *argd, and **kwargs
    are passed to func. "crontab" follows aicron notation.



.. py:method:: setconf(name, value)

method store_value_to_db in module biothings.utils.configuration

store_value_to_db(name, value) method of biothings.utils.configuration.ConfigurationWrapper instance



.. py:data:: sm

This is a instance of type: <class 'biothings.hub.dataload.source.SourceManager'>


.. py:method:: snapshot(snapshot_env, index, snapshot=None, recreate_repo=False, *, dry_run=False)

method run_snapshot in module biothings.hub.dataindex.snapshooter

run_snapshot(snapshot_env, index, snapshot=None, recreate_repo=False, *, dry_run=False) method of biothings.hub.dataindex.snapshooter.SnapshotManager instance
    Create one snapshot per index in the repository of a configured snapshot environment.
    The command uses ``SnapshotManager.run_snapshot()``; the underlying
    ``SnapshotManager.create_snapshot()`` provides the single-index operation.
    Lists delegate to ``SnapshotManager.create_snapshots()``, which reuses ``create_snapshot()``
    for each index. Call ``ssm.create_snapshots(snapshot_env, indices)`` directly for batch
    execution; ``dry_run`` is available through ``run_snapshot()`` only.
    ``index`` accepts one name or a list of exact index names. Each snapshot defaults to
    its index's name. A custom ``snapshot`` name must be one exact concrete name;
    selectors such as ``*`` and ``_all`` are rejected before side effects. Custom
    names and ``recreate_repo=True`` require a single index.

    ``dry_run=True`` returns a read-only preview. Batch preflight skips missing source
    indices and rejects aliases, wildcards, duplicate names, unregistered indices,
    read-only repositories, and snapshots already running before submitting jobs.

    Existing single-index calls keep their native task and result behavior. A list
    returns one tracked batch task with per-index results. Indices from the same build
    run sequentially. A runtime failure raises ``SnapshotBatchError`` with successful,
    skipped, and failed entries in its ``results`` attribute; a batch is not atomic.

    Snapshot creation workflows for the same build are serialized across native
    single, batch and automated paths in one Hub event loop. Creation workflows
    sharing a repository and snapshot name are also serialized across builds.
    Creation monitoring checks the created snapshot UUID and source index before
    accepting success. Cancellation of a queued workflow prevents its workers
    from starting. An admitted mutation worker finishes before its workflow
    releases the build gate. Snapshot and index job completion update their own
    job records rather than the latest job on the build. See the coordination
    limits under ``restore_snapshot`` below.

    CLI preview:

    .. code-block:: bash

        biothings-cli hub run snapshot s3_env '["index_a", "index_b"]' --dry-run

    Python callers should use ``SnapshotManager.create_snapshot()`` instead of
    ``snapshot()``. The old manager method preserves its original signature and
    single-index behavior, and emits ``DeprecationWarning`` with the caller's location.
    This deprecation applies only to the Python manager method. The ``snapshot``
    CLI command and ``PUT /snapshot`` endpoint remain the public entry points,
    using ``run_snapshot()`` without a deprecation notice.



.. py:method:: restore_snapshot(snapshot_env, snapshot, index=None, *, repository=None, include_aliases=False, index_settings=None, ignore_index_settings=None, recovery_timeout=None, dry_run=False)

method run_restore in module biothings.hub.dataindex.snapshooter

    Restore one snapshot or a list on the cluster selected by the
    destination snapshot environment in ``SNAPSHOT_CONFIG``. Every snapshot must
    be complete and contain exactly one index. Its metadata supplies the destination
    index name; ``index`` optionally renames a single destination. Existing indices
    and aliases, duplicate destinations, and missing or incomplete snapshots block
    the whole batch before submission. No source Hub build registration is needed.
    Repositories must already be registered on the destination; read-only
    registrations are supported. This command does not register or modify them.

    Repository lookup follows this order, independently for each snapshot:

    1. ``repository`` / ``--repository`` is an exact override. A missing repository,
       missing snapshot, or incomplete snapshot blocks the restore without fallback.
    2. Reuse the actual repository recorded in local snapshot records, then published
       release documents. Known document URLs come from local publishing records;
       existing ``VERSION_URLS`` catalogs provide other full-release document URLs.
       A document must match ``metadata.snapshot_name`` exactly, and its recorded
       repository must be registered on the destination and contain that snapshot.
    3. Search registered repositories matching the configured name's template family.
       For example, ``drug_repository-$(Y)`` searches ``drug_repository-*``, including
       historical years. Build-field placeholders in repository names also become
       wildcards. A literal configured name searches that repository only. A name
       consisting entirely of placeholders requires recorded metadata or an override.

    Missing recorded repositories, missing snapshots at recorded locations, and
    missing release documents allow fallback. Permission, connection, malformed
    catalog, and incomplete-snapshot errors stop the lookup. Multiple matching
    repositories require ``--repository``; no match reports whether a destination
    repository or the snapshot is missing. Dry-run rows include ``repository_source``
    for successful lookups and candidate repository names for ambiguous matches.
    Release documents are read once per batch, using existing
    ``STANDALONE_AWS_CREDENTIALS`` for private S3 releases. Catalog lookup may need
    to download multiple full-release documents because catalogs do not index
    snapshot names. No configuration changes are required; absent catalogs and
    publishing records simply skip release-document lookup.

    Only the repository name participates in family search. Unrelated creation
    settings such as a build-templated ``base_path`` are not formatted; Elasticsearch
    uses the existing repository registration. The resolved repository is retained
    through submission, where the snapshot identity and destination are rechecked.
    The command runs preflight and the final submission checks in workers so
    catalog downloads and Elasticsearch requests do not block the Hub. Execution
    reuses the resolved plan. Dry runs also return a tracked job; the CLI waits
    for the preview unless detached with ``--no-wait``.

    ``SnapshotManager.restore()`` delegates a single restore to the environment;
    ``restore_many()`` uses the same executor for a batch. ``run_restore()`` handles
    command dispatch and ``dry_run=True`` previews. Submission and recovery monitoring use
    ``ESIndexer.restore()`` and ``get_restore_status()``. The task completes after
    recovery, not merely after Elasticsearch accepts the request. Monitoring has
    no deadline by default (``recovery_timeout=None``). A positive finite
    ``recovery_timeout`` limits monitoring per snapshot, in seconds. Detaching with
    ``hub run --no-wait`` leaves monitoring running in the Hub. Monitoring errors
    are retried up to three consecutive failures; uncertain restore submissions
    are not retried.

    The plan retains both the source index and snapshot UUID. The metadata read
    used by ``ESIndexer.restore()`` must still identify that exact, complete,
    single-index snapshot before submission. Destination names are literal,
    including names containing ``$``. Once Elasticsearch accepts the request,
    the submission worker captures the destination index UUID. Every recovery
    status read is checked against that UUID both before and after it runs.
    A changed destination ends monitoring without deleting the replacement.

    A confirmed recovery failure triggers automatic deletion of the failed
    destination, after checking that its index UUID has not changed. The error
    reports whether cleanup succeeded, failed, or was skipped. Successful batch
    members remain available. Fix the reported recovery problem before retrying.
    A timeout, cancellation before cleanup, or uncertain submission or monitoring
    outcome leaves the destination in place because Elasticsearch may still be
    recovering it. Once failed-destination cleanup starts, cancellation waits for
    its outcome and reports whether the destination was removed or cleanup failed
    or was skipped. Check recovery and existence before retrying; wait for recovery
    to finish or remove the failed destination after verifying it is safe to do so.

    Source aliases are excluded by default; set ``include_aliases=True`` to restore
    them. Restored indices may join existing destination aliases, causing those
    aliases to query both existing and restored data. Existing alias targets are
    retained. Saved alias names are unavailable during preflight, so the warning
    applies whenever aliases are requested, even without a known conflict.
    The CLI asks for confirmation before submitting the batch, including with
    ``hub run --no-wait``. Noninteractive use requires ``hub run --yes``; the
    warning is still displayed. Dry runs display the warning without prompting.
    Global state is excluded. ``index_settings`` and ``ignore_index_settings``
    pass destination settings options to ``ESIndexer.restore()``. Batch results
    retain every snapshot's outcome. A failed batch raises ``RestoreBatchError``
    with those outcomes in ``results``; the CLI includes them in the error text.
    A batch is not atomic. Cancellation stops monitoring, while an accepted
    Elasticsearch restore may continue.

    Participating snapshot/repository mutations and restore submissions share an
    in-process gate, including across different repository registrations. It is
    released before long-running creation or recovery polling. A synchronous
    call on the Hub event loop fails with a busy/retry error if the gate is held,
    rather than waiting on that thread. This coordinates participating operations
    in this Hub process; it does not lock other Hubs, direct Elasticsearch clients
    or unrelated index-management commands. Those writers must be coordinated
    separately. Elasticsearch restores and deletes by name, so an external
    replacement between the last identity check and the request cannot be made
    atomic by these checks. The initial destination UUID capture has the same
    boundary. Mongo job updates require MongoDB 4.2 or newer and atomically update
    the identified job and affected metadata entries. Lightweight HubDB backends
    replace the jobs list and affected metadata maps, requiring separate
    coordination with out-of-process or otherwise concurrent writers of those
    fields. Other legacy registrars that replace whole build documents also
    require separate coordination.

    The existing ``restore`` command restores Hub database backups. ``install``
    continues to install published releases. Application-specific build discovery
    and alias staging belong in custom hooks.

    .. code-block:: bash

        biothings-cli hub run restore_snapshot target_env '["snapshot_a", "snapshot_b"]' --dry-run
        biothings-cli hub run restore_snapshot target_env snapshot_a --repository drug_repository-2024 --dry-run
        biothings-cli hub run --no-wait restore_snapshot target_env '["snapshot_a", "snapshot_b"]'
        biothings-cli hub run --yes --no-wait restore_snapshot target_env snapshot_a --include-aliases
        biothings-cli hub history <id> --wait



.. py:method:: snapshot_cleanup(env=None, keep=3, group_by='build_config', dryrun=True, **filters)

method cleanup in module biothings.hub.dataindex.snapshooter

cleanup(env=None, keep=3, group_by='build_config', dryrun=True, **filters) method of biothings.hub.dataindex.snapshooter.SnapshotManager instance
    Delete past snapshots and keep only the most recent ones.

    Examples:
        >>> snapshot_cleanup()
        >>> snapshot_cleanup("s3_outbreak")
        >>> snapshot_cleanup("s3_outbreak", keep=0)



.. py:data:: snapshot_config




.. py:method:: snapshot_info(env=None, remote=False)

method snapshot_info in module biothings.hub.dataindex.snapshooter

snapshot_info(env=None, remote=False) method of biothings.hub.dataindex.snapshooter.SnapshotManager instance



.. py:method:: source_info(name, debug=False)

method get_source in module biothings.hub.dataload.source

get_source(name, debug=False) method of biothings.hub.dataload.source.SourceManager instance



.. py:method:: source_reset(name, key='upload', subkey=None)

method reset in module biothings.hub.dataload.source

reset(name, key='upload', subkey=None) method of biothings.hub.dataload.source.SourceManager instance
    Reset, ie. delete, internal data (src_dump document) for given source name, key subkey.
    This method is useful to clean outdated information in Hub's internal database.

    Ex: key=upload, name=mysource, subkey=mysubsource, will delete entry in corresponding
        src_dump doc (_id=mysource), under key "upload", for sub-source named "mysubsource"

    "key" can be either 'download', 'upload' or 'inspect'. Because there's no such notion of subkey for
    dumpers (ie. 'download', subkey is optional.



.. py:method:: source_save_mapping(name, mapping=None, dest='master', mode='mapping')

method save_mapping in module biothings.hub.dataload.source

save_mapping(name, mapping=None, dest='master', mode='mapping') method of biothings.hub.dataload.source.SourceManager instance



.. py:method:: sources(id=None, debug=False, detailed=False)

method get_sources in module biothings.hub.dataload.source

get_sources(id=None, debug=False, detailed=False) method of biothings.hub.dataload.source.SourceManager instance



.. py:data:: ssm

This is a instance of type: <class 'biothings.hub.dataindex.snapshooter.SnapshotManager'>


.. py:method:: start_api(api_id)

method start_api in module biothings.hub.api.manager

start_api(api_id) method of biothings.hub.api.manager.APIManager instance



.. py:method:: status(managers)

function status in module biothings.hub

status(managers)
    Return a global hub status (number or sources, documents, etc...)
    according to available managers



.. py:method:: stop(force=False)

method stop in module biothings.utils.hub

stop(force=False) method of biothings.utils.hub.HubShell instance



.. py:method:: stop_api(api_id)

method stop_api in module biothings.hub.api.manager

stop_api(api_id) method of biothings.hub.api.manager.APIManager instance



.. py:data:: sym

This is a instance of type: <class 'biothings.hub.databuild.syncer.SyncerManager'>


.. py:method:: sync(backend_type, old_db_col_names, new_db_col_names, diff_folder=None, batch_size=10000, mode=None, target_backend=None, steps=['mapping', 'content', 'meta', 'post'], debug=False)

method sync in module biothings.hub.databuild.syncer

sync(backend_type, old_db_col_names, new_db_col_names, diff_folder=None, batch_size=10000, mode=None, target_backend=None, steps=['mapping', 'content', 'meta', 'post'], debug=False) method of biothings.hub.databuild.syncer.SyncerManager instance



.. py:method:: top(action='summary')

method top in module biothings.utils.manager

top(action='summary') method of biothings.utils.manager.JobManager instance



.. py:data:: tqueue

This is a instance of type: <class 'concurrent.futures.thread.ThreadPoolExecutor'>


.. py:data:: um

This is a instance of type: <class 'biothings.hub.dataload.uploader.UploaderManager'>


.. py:method:: unregister_url(url=None, name=None)

method unregister_url in module biothings.hub.dataplugin.assistant

unregister_url(url=None, name=None) method of biothings.hub.dataplugin.assistant.AssistantManager instance



.. py:method:: update_build_conf(name, doc_type, sources, roots=[], builder_class=None, params={}, archived=False)

method update_build_configuration in module biothings.hub.databuild.builder

update_build_configuration(name, doc_type, sources, roots=[], builder_class=None, params={}, archived=False) method of biothings.hub.databuild.builder.BuilderManager instance



.. py:method:: update_metadata(indexer_env, index_name, build_name=None, _meta=None)

method update_metadata in module biothings.hub.dataindex.indexer

update_metadata(indexer_env, index_name, build_name=None, _meta=None) method of biothings.hub.dataindex.indexer.IndexManager instance
    Update _meta field of the index mappings, basing on
        1. the _meta value provided, including {}.
        2. the _meta value of the build_name in src_build.
        3. the _meta value of the build with the same name as the index.

    Examples:
        update_metadata("local", "mynews_201228_vsdevjd")
        update_metadata("local", "mynews_201228_vsdevjd", _meta={})
        update_metadata("local", "mynews_201228_vsdevjd", _meta={"author":"b"})
        update_metadata("local", "mynews_201228_current", "mynews_201228_vsdevjd")



.. py:method:: update_source_meta(src, dry=False)

method update_source_meta in module biothings.hub.dataload.uploader

update_source_meta(src, dry=False) method of biothings.hub.dataload.uploader.UploaderManager instance
    Trigger update for registered resource named 'src'.



.. py:method:: upgrade(code_base)

function upgrade in module biothings.hub

upgrade(code_base)
    Upgrade (git pull) repository for given code base name ("biothings_sdk" or "application")



.. py:method:: upload(src, *args, **kwargs)

method upload_src in module biothings.hub.dataload.uploader

upload_src(src, *args, **kwargs) method of biothings.hub.dataload.uploader.UploaderManager instance
    Trigger upload for registered resource named 'src'.
    Other args are passed to uploader's load() method



.. py:method:: upload_all(raise_on_error=False, **kwargs)

method upload_all in module biothings.hub.dataload.uploader

upload_all(raise_on_error=False, **kwargs) method of biothings.hub.dataload.uploader.UploaderManager instance
    Trigger upload processes for all registered resources.
    `**kwargs` are passed to upload_src() method



.. py:method:: upload_info()

method upload_info in module biothings.hub.dataload.uploader

upload_info() method of biothings.hub.dataload.uploader.UploaderManager instance



.. py:method:: validate_mapping(mapping, env)

method validate_mapping in module biothings.hub.dataindex.indexer

validate_mapping(mapping, env) method of biothings.hub.dataindex.indexer.IndexManager instance



.. py:method:: versions(src, method_name, *args, **kwargs)

method call in module biothings.hub.dataload.dumper

call(src, method_name, *args, **kwargs) method of biothings.hub.dataload.dumper.DumperManager instance
    Create a dumper for datasource "src" and call method "method_name" on it,
    with given arguments. Used to create arbitrary calls on a dumper.
    "method_name" within dumper definition must a coroutine.



.. py:method:: whatsnew(build_name=None, old=None)

method whatsnew in module biothings.hub.databuild.builder

whatsnew(build_name=None, old=None) method of biothings.hub.databuild.builder.BuilderManager instance
    Return datasources which have changed since last time
    (last time is datasource information from metadata, either from
    given old src_build doc name, or the latest found if old=None)
