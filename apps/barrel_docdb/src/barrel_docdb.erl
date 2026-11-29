%%%-------------------------------------------------------------------
%%% @author Benoit Chesneau
%%% @copyright (C) 2024, Benoit Chesneau
%%% @doc barrel_docdb - Public API for barrel_docdb
%%%
%%% This module provides the main public API for interacting with
%%% barrel_docdb databases. It supports:
%%%
%%% <ul>
%%%   <li>Database lifecycle management (create, open, close, delete)</li>
%%%   <li>Document CRUD operations with MVCC revision control</li>
%%%   <li>Binary attachments stored efficiently with BlobDB</li>
%%%   <li>Secondary indexes (views) with automatic updates</li>
%%%   <li>Changes feed for tracking document modifications</li>
%%%   <li>Replication primitives for syncing databases</li>
%%% </ul>
%%%
%%% == Quick Start ==
%%%
%%% ```
%%% %% Create a database
%%% {ok, _} = barrel_docdb:create_db(<<"mydb">>),
%%%
%%% %% Store a document
%%% {ok, #{<<"id">> := DocId, <<"rev">> := Rev}} =
%%%     barrel_docdb:put_doc(<<"mydb">>, #{
%%%         <<"id">> => <<"doc1">>,
%%%         <<"type">> => <<"user">>,
%%%         <<"name">> => <<"Alice">>
%%%     }),
%%%
%%% %% Retrieve the document
%%% {ok, Doc} = barrel_docdb:get_doc(<<"mydb">>, <<"doc1">>),
%%%
%%% %% Update the document (must include _rev)
%%% {ok, _} = barrel_docdb:put_doc(<<"mydb">>, Doc#{<<"name">> => <<"Bob">>}),
%%%
%%% %% Delete the document
%%% {ok, _} = barrel_docdb:delete_doc(<<"mydb">>, DocId).
%%% '''
%%%
%%% == Document Structure ==
%%%
%%% Documents are Erlang maps with the following special keys:
%%%
%%% <ul>
%%%   <li>`<<"id">>' - Document identifier (auto-generated if not provided)</li>
%%%   <li>`<<"_rev">>' - Revision identifier (managed by the system)</li>
%%%   <li>`<<"_deleted">>' - Set to `true' for deleted documents</li>
%%% </ul>
%%%
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_docdb).

-include("barrel_docdb.hrl").

%% Durable, node-global control-plane database (node id, per-db data_dir
%% index, etc.). Not replicated.
-define(SYSTEM_DB, <<"_barrel_system">>).

%% System documents go through put_local_doc/3 only -- this database
%% never stores an attachment or a real (revtree-backed) document, so
%% both the RocksDB write buffer it asks for and the attachment store
%% barrel_db_server otherwise opens unconditionally are pure waste sized
%% for a workload this database never has. Measured on a real deployment
%% (hecate-agora, 2026-09-05): the stock defaults (64MB write_buffer_size,
%% a full second RocksDB instance for attachments) cost this one database
%% ~148MB on disk -- almost entirely RocksDB's own WAL/MANIFEST
%% preallocation, not a single byte of it proportional to the handful of
%% small docs actually stored. `none' skips the attachment store
%% entirely (see barrel_att_store_none); 4MB is still generous headroom
%% for node-id/config-sized documents while cutting the docs store's own
%% WAL preallocation from ~70MB to ~4.4MB.
%% purge_existing reclaims the attachments/ dir an upgraded node still has.
-define(SYSTEM_DB_OPTS, #{
    att_opts => #{backend => none, purge_existing => true},
    store_opts => #{write_buffer_size => 4 * 1024 * 1024}
}).

%% Database lifecycle
-export([
    create_db/1,
    create_db/2,
    open_db/1,
    reopen_db/1,
    db_exists/2,
    close_db/1,
    delete_db/1,
    delete_db/2,
    db_info/1,
    db_pid/1,
    list_dbs/0,
    validate_db_name/1
]).

%% Reserved paths: directories no database may use
-export([
    reserve_path/1,
    release_path/1,
    reserve_path_watched/1,
    reserve_path_watched/2,
    release_path_watched/2,
    path_reservation/1
]).

%% Internal: remembered per-db data dirs, read by barrel_docdb_paths and
%% recorded by restore
-export([
    remembered_db_dirs/0,
    remember_db_dir/2
]).

%% Timeline (branch, merge)
-export([
    branch_db/3,
    list_branches/1,
    merge_branch/2
]).

%% Document CRUD
-export([
    put_doc/2,
    put_doc/3,
    put_docs/2,
    put_docs/3,
    get_doc/2,
    get_doc/3,
    get_docs/2,
    get_docs/3,
    delete_doc/2,
    delete_doc/3,
    fold_docs/3,
    fold_docs/4,
    get_conflicts/2,
    resolve_conflict/4
]).

%% Attachments
-export([
    put_attachment/4,
    put_attachment/5,
    get_attachment/3,
    delete_attachment/3,
    delete_attachment/4,
    list_attachments/2,
    get_attachment_info/3
]).

%% Attachment Streaming API
-export([
    open_attachment_stream/3,
    open_attachment_stream/4,
    read_attachment_range/5,
    att_changes/2,
    att_changes/3,
    att_floor/1,
    diff_attachments/2,
    diff_attachments/3,
    touch_attachment/4,
    att_state/3,
    att_list/2,
    flush_attachments/1,
    att_capabilities/1,
    rebuild_attachment_feed/1,
    read_attachment_chunk/1,
    close_attachment_stream/1,
    open_attachment_writer/4,
    open_attachment_writer/5,
    write_attachment_chunk/2,
    finish_attachment_writer/1,
    abort_attachment_writer/1
]).

%% Query (declarative queries using path index)
-export([
    find/2,
    find/3,
    explain/2,
    query/2,
    query/3
]).

%% Changes
-export([
    get_changes/2,
    get_changes/3,
    read_feed/3,
    subscribe_changes/2,
    subscribe_changes/3
]).

%% Tagged outbox (durable work queue written with the doc batch)
-export([
    outbox_fold/4,
    outbox_fold/5,
    outbox_ack/3
]).

%% Embedding column (computed vectors written back by an indexer)
-export([
    set_doc_embedding/4
]).

%% Replication primitives (version-vector protocol)
-export([
    put_version/5,
    get_doc_state/2,
    stub_stats/1,
    put_doc_state/4,
    put_doc_state/5,
    repair_doc_bodies/3,
    diff_states/2,
    diff_versions/2,
    get_doc_for_replication/2
]).

%% Retained history log (every applied write, within the retention window)
-export([
    fold_history/3,
    fold_history/4,
    get_doc_versions/2,
    get_version_body/3,
    get_version_body/4,
    history_floor/1,
    sweep_retention/1,
    sweep_ttl/1
]).

%% Local documents (for checkpoints, not replicated)
-export([
    put_local_doc/3,
    put_local_doc/4,
    get_local_doc/2,
    delete_local_doc/2,
    fold_local_docs/4
]).

%% System documents (global, not replicated, stored in _barrel_system db)
-export([
    put_system_doc/2,
    get_system_doc/1,
    delete_system_doc/1,
    fold_system_docs/3,
    ensure_system_db/0,
    node_id/0
]).

%% HLC (Hybrid Logical Clock) for distributed time synchronization
-export([
    get_hlc/0,
    sync_hlc/1,
    new_hlc/0
]).

-export([backup_db/2, backup_db/3, restore_db/2, restore_db/3]).

-export([db_instance_id/1, db_observed_version/1, store_env/1]).

-ifdef(TEST).
-export([writer_call/2]).
-endif.

%% Path Subscriptions (real-time document change notifications)
-export([
    subscribe/2,
    subscribe/3,
    unsubscribe/1
]).

%% Query Subscriptions (real-time query-based change notifications)
-export([
    subscribe_query/2,
    subscribe_query/3,
    unsubscribe_query/1
]).

%%====================================================================
%% Database Lifecycle
%%====================================================================

%% @doc Create a new database with default options.
%%
%% Creates a new database with the given name using default settings.
%% The database will be stored in the default data directory.
%%
%% == Example ==
%% ```
%% {ok, Pid} = barrel_docdb:create_db(<<"mydb">>).
%% '''
%%
%% @param Name The database name as a binary
%% @returns `{ok, Pid}' on success, `{error, already_exists}' if database exists
%% @see create_db/2
-spec create_db(binary()) -> {ok, pid()} | {error, term()}.
create_db(Name) ->
    create_db(Name, #{}).

%% @doc Create a new database with options.
%%
%% Creates a new database with custom configuration options.
%%
%% == Options ==
%% <ul>
%%   <li>`data_dir' - Directory to store database files (default: `/tmp/barrel_data')</li>
%%   <li>`store_opts' - RocksDB options for document store, e.g.
%%       `#{write_buffer_size => 4194304}' for a database that will only
%%       ever hold a handful of small documents -- the 64MB RocksDB
%%       default preallocates a WAL sized for a write-heavy workload
%%       (~1.1x write_buffer_size) regardless of how little is actually
%%       written</li>
%%   <li>`att_opts' - RocksDB options for attachment store, or
%%       `#{backend => none}' to skip opening an attachment store
%%       entirely for a database that will never store one (see
%%       {@link barrel_att_store_none}) -- avoids paying a second,
%%       identically-sized fixed RocksDB floor for a feature that's
%%       never used</li>
%%   <li>`encryption' - `disabled | default | #{provider => Mod}': encrypt
%%       both stores at rest (RocksDB EncryptedEnv, AES-256-CTR) with a
%%       per-database key resolved by `barrel_keyprovider'. Runtime config
%%       like `channels': pass it again on every reopen. A database cannot
%%       change between plaintext and encrypted after creation
%%       (default: `disabled')</li>
%%   <li>`max_group' - Maximum number of write requests committed in one
%%       batch. Writes waiting at the database are committed together,
%%       with one sync when any of them asked for it (default: `256')</li>
%%   <li>`write_chunk' - Documents after which an unsynced group is
%%       handed to the database's committer, so the next group is built
%%       while this one is written (default: `16')</li>
%%   <li>`read_only' - `true' refuses every write (documents, local docs,
%%       attachments, replication) with `{error, read_only}' and runs no
%%       compaction, retention or TTL sweep. Runtime config: pass it on
%%       every open (default: `false')</li>
%% </ul>
%%
%% == Example ==
%% ```
%% {ok, Pid} = barrel_docdb:create_db(<<"mydb">>, #{
%%     data_dir => "/var/lib/barrel"
%% }).
%% '''
%%
%% The returned pid and the database name are interchangeable across the
%% API (documents, subscriptions, branches, ...); the name is the stable
%% identity, the pid a convenience.
%%
%% @param Name The database name as a binary
%% @param Opts Configuration options map
%% @returns `{ok, Pid}' on success, `{error, already_exists}' if database exists
-spec create_db(binary(), map()) -> {ok, pid()} | {error, term()}.
create_db(Name, Opts) when is_binary(Name) ->
    case validate_db_name(Name) of
        ok ->
            case get_db(Name) of
                {ok, _Pid} ->
                    {error, already_exists};
                {error, not_found} ->
                    case barrel_db_sup:start_db(Name, Opts) of
                        {ok, _Pid} = Ok ->
                            register_db_dir(Name, Opts),
                            Ok;
                        Err ->
                            Err
                    end;
                {error, {db_failed, _}} = Failed ->
                    Failed
            end;
        {error, _} = Err ->
            Err
    end.

%% @doc Validate a database name.
%% Accepts: lowercase alphanumerics, underscore, hyphen. First char must
%% be alphanumeric. Length 1..63. Internal system databases (prefix `_')
%% are accepted to support `_barrel_system' and similar.
-spec validate_db_name(binary()) -> ok | {error, invalid_db_name}.
validate_db_name(<<"_", Rest/binary>>) ->
    validate_db_name_chars(Rest);
validate_db_name(Name) when is_binary(Name) ->
    Size = byte_size(Name),
    if
        Size < 1; Size > 63 -> {error, invalid_db_name};
        true -> validate_db_name_chars(Name)
    end.

validate_db_name_chars(<<>>) -> ok;
validate_db_name_chars(<<C, Rest/binary>>) when
        (C >= $a andalso C =< $z);
        (C >= $0 andalso C =< $9);
        C =:= $_; C =:= $- ->
    validate_db_name_chars(Rest);
validate_db_name_chars(_) ->
    {error, invalid_db_name}.

%% @doc Open an existing database.
%%
%% Returns the pid of an already running database. Databases are
%% automatically opened when created and remain open until explicitly
%% closed or the application stops.
%%
%% == Example ==
%% ```
%% {ok, Pid} = barrel_docdb:open_db(<<"mydb">>).
%% '''
%%
%% A database whose writer kept crashing past its restart budget is
%% failed: this returns `{error, {db_failed, Reason}}' until
%% {@link reopen_db/1} or {@link delete_db/1}.
%%
%% @param Name The database name as a binary
%% @returns `{ok, Pid}' if database is open, `{error, not_found}' otherwise
-spec open_db(binary()) -> {ok, pid()} | {error, term()}.
open_db(Name) when is_binary(Name) ->
    get_db(Name).

%% @doc Restart a failed database with the config it last ran with.
%%
%% A crashed writer restarts on its own (3 times within 60 seconds);
%% past that the database is failed and stays down. Fix the cause, then:
%%
%% ```
%% {error, {db_failed, _Reason}} = barrel_docdb:open_db(<<"mydb">>),
%% {ok, Pid} = barrel_docdb:reopen_db(<<"mydb">>).
%% '''
%%
%% Returns `{ok, Pid}' for a database already running and
%% `{error, not_found}' for one that is neither running nor failed.
-spec reopen_db(binary()) -> {ok, pid()} | {error, term()}.
reopen_db(Name) when is_binary(Name) ->
    case get_db(Name) of
        {ok, _Pid} = Ok ->
            Ok;
        {error, {db_failed, _}} ->
            case barrel_db_watch:clear_failure(Name) of
                {ok, Config} ->
                    ok = barrel_db_server:release_stale_refs(Name),
                    barrel_db_sup:start_db(Name, Config);
                not_found ->
                    get_db(Name)
            end;
        {error, _} = Err ->
            Err
    end.

%% @doc Whether `Name' is open or has files on disk, under the
%% `data_dir' option, else its remembered or the default data dir.
-spec db_exists(binary(), map()) -> boolean().
db_exists(Name, Opts) when is_binary(Name), is_map(Opts) ->
    case get_db(Name) of
        {ok, _Pid} ->
            true;
        {error, _} ->
            Dir = closed_db_data_dir(Name, Opts),
            filelib:is_dir(filename:join([Dir, binary_to_list(Name), "docs"]))
    end.

%% @doc Back up a database into `Dir', which must not exist: a copy of
%% its documents and attachments at one instant, taken while it stays
%% open, with a `MANIFEST.json'. See barrel_db_backup.
-spec backup_db(binary() | pid(), file:filename_all()) ->
    {ok, map()} | {error, term()}.
backup_db(Db, Dir) ->
    backup_db(Db, Dir, #{}).

-spec backup_db(binary() | pid(), file:filename_all(), map()) ->
    {ok, map()} | {error, term()}.
backup_db(Db, Dir, Opts) ->
    barrel_db_backup:backup(Db, Dir, Opts).

%% @doc Restore a backup as database `Name' and open it. The restored
%% database is a new author (new source id and writer id); `Name' may be
%% the original name. Opts are create_db/2 options; `retention_period'
%% defaults to the backup's. With `open => false' it only puts the files
%% in place and returns `{ok, DbPath}'.
-spec restore_db(file:filename_all(), binary()) -> {ok, pid()} | {error, term()}.
restore_db(Dir, Name) ->
    restore_db(Dir, Name, #{}).

-spec restore_db(file:filename_all(), binary(), map()) ->
    {ok, pid()} | {ok, string()} | {error, term()}.
restore_db(Dir, Name, Opts) ->
    barrel_db_backup:restore(Dir, Name, Opts).

%% @doc Fork a database into a new branch (timeline). `Parent' is the
%% database name or the pid returned by create_db/2. See
%% barrel_timeline:branch_db/3 for the options.
-spec branch_db(binary() | pid(), binary(), map()) ->
    {ok, pid()} | {error, term()}.
branch_db(Parent, BranchName, Opts) ->
    case resolve_db_name(Parent) of
        {ok, ParentName} ->
            barrel_timeline:branch_db(ParentName, BranchName, Opts);
        {error, _} = Err ->
            Err
    end.

%% @doc The OPEN branches of a database (a branch that exists on disk
%% but is not running is not listed). `Parent' is the database name or
%% the pid from create_db/2; an unknown reference lists nothing.
-spec list_branches(binary() | pid()) -> [binary()].
list_branches(Parent) ->
    case resolve_db_name(Parent) of
        {ok, ParentName} -> barrel_timeline:list_branches(ParentName);
        {error, _} -> []
    end.

%% @doc Merge a branch's edits back into its parent. `Branch' is the
%% branch database name or the pid from create_db/2. See
%% barrel_timeline:merge_branch/2.
-spec merge_branch(binary() | pid(), map()) -> {ok, map()} | {error, term()}.
merge_branch(Branch, Opts) ->
    case resolve_db_name(Branch) of
        {ok, BranchName} -> barrel_timeline:merge_branch(BranchName, Opts);
        {error, _} = Err -> Err
    end.

%% @doc Close a database.
%%
%% Stops the database process and releases resources. The database
%% can be reopened by calling `create_db/1' again.
%%
%% == Example ==
%% ```
%% ok = barrel_docdb:close_db(<<"mydb">>).
%% '''
%%
%% @param Db Database name or pid
%% @returns `ok' on success, `{error, not_found}' if database doesn't exist
-spec close_db(binary() | pid()) -> ok | {error, term()}.
close_db(Name) when is_binary(Name) ->
    case get_db(Name) of
        {ok, Pid} ->
            barrel_db_server:stop(Pid),
            ok;
        {error, _} = Error ->
            Error
    end;
close_db(Pid) when is_pid(Pid) ->
    barrel_db_server:stop(Pid),
    ok.

%% @doc Delete a database and all its data.
%%
%% Permanently removes the database, including all documents, attachments,
%% and indexes. This operation cannot be undone.
%%
%% == Example ==
%% ```
%% ok = barrel_docdb:delete_db(<<"mydb">>).
%% '''
%%
%% @param Name The database name as a binary
%% @returns `ok' on success (also returns `ok' if database doesn't exist)
-spec delete_db(binary()) -> ok | {error, term()}.
delete_db(Name) when is_binary(Name) ->
    delete_db(Name, #{}).

%% @doc Delete a database, locating a CLOSED database's files under its
%% `data_dir'. Resolution order: the `data_dir' option, else the dir
%% remembered when the db was created with a per-db `data_dir' (see
%% {@link create_db/2}), else the app env default. Open databases are
%% stopped first, using their actual path.
%%
%% Databases created before per-db `data_dir' was remembered have no
%% record; pass their `data_dir' explicitly via this function.
%%
%% An attachment backend with state beyond its local directory (S3) is
%% given a chance to erase it first: automatic if the database is open,
%% otherwise only if `att_opts' is given here too (nothing else can
%% recover S3 credentials for an already-closed database).
-spec delete_db(binary(), map()) -> ok | {error, term()}.
delete_db(Name, Opts) when is_binary(Name), is_map(Opts) ->
    case validate_db_name(Name) of
        ok ->
            do_delete_db(Name, Opts);
        {error, _} = Err ->
            Err
    end.

%% The path stays claimed from before the server stops until the files
%% are gone, so no reservation lands on a half-deleted directory.
do_delete_db(Name, Opts) ->
    Result = case get_db(Name) of
        {ok, Pid} ->
            {ok, Info} = barrel_db_server:info(Pid),
            DbPath = maps:get(db_path, Info),
            with_delete_claim(Name, DbPath, fun(Ref) ->
                {ok, AttRef} = barrel_db_server:get_att_ref(Pid),
                destroy_att_store(AttRef, Name, DbPath),
                barrel_db_server:stop(Pid),
                %% Remove data directory via stdlib (no shell, no injection).
                checked_del_db_dir(Ref, DbPath)
            end);
        {error, {db_failed, _}} ->
            %% its handles are released; locate it with its last config
            Opts1 = case barrel_db_watch:clear_failure(Name) of
                {ok, Config} -> maps:merge(Config, Opts);
                not_found -> Opts
            end,
            ok = barrel_db_server:release_stale_refs(Name),
            DataDir = closed_db_data_dir(Name, Opts1),
            DbPath = filename:join(DataDir, binary_to_list(Name)),
            with_delete_claim(Name, DbPath, fun(Ref) ->
                maybe_destroy_closed_att_store(Name, DbPath, Opts1),
                checked_del_db_dir(Ref, DbPath)
            end);
        {error, not_found} ->
            %% Not open: resolve the on-disk location from the option,
            %% the remembered per-db data_dir, or the app env default.
            DataDir = closed_db_data_dir(Name, Opts),
            DbPath = filename:join(DataDir, binary_to_list(Name)),
            with_delete_claim(Name, DbPath, fun(Ref) ->
                maybe_destroy_closed_att_store(Name, DbPath, Opts),
                checked_del_db_dir(Ref, DbPath)
            end)
    end,
    case Result of
        {error, {reserved_path, _}} -> Result;
        _ -> forget_db_dir(Name), Result
    end.

with_delete_claim(Name, DbPath, Fun) ->
    case barrel_docdb_paths:claim(DbPath, {delete, Name}) of
        {ok, Ref} ->
            try Fun(Ref) after barrel_docdb_paths:release(Ref) end;
        {error, _} = Error ->
            Error
    end.

checked_del_db_dir(Ref, DbPath) ->
    case barrel_docdb_paths:check(Ref) of
        ok -> del_db_dir(DbPath);
        {error, _} = Error -> Error
    end.

%% Best-effort: an attachment backend without extra state to erase (the
%% default RocksDB one) returns {error, unsupported}, and del_db_dir right
%% after this already removes everything it owns anyway. Wrapped in a
%% catch-all: the documented {error, _} returns are already handled above,
%% this is only for a genuine, unexpected crash deeper in the call chain --
%% closing the caller's own handle (and removing the local directory)
%% matters more than a clean exit from this one best-effort step, so a
%% crash here is logged and swallowed rather than aborting the delete.
destroy_att_store(AttRef, Name, DbPath) ->
    AttPath = filename:join(DbPath, "attachments"),
    try barrel_att_store:destroy(AttRef, Name) of
        ok -> ok;
        {error, unsupported} -> ok;
        {error, Reason} ->
            logger:warning("barrel_docdb: attachment destroy for ~ts (~s) failed: ~p",
                           [Name, AttPath, Reason])
    catch
        Class:Reason:Stack ->
            logger:warning("barrel_docdb: attachment destroy for ~ts (~s) crashed: ~p",
                           [Name, AttPath, {Class, Reason, Stack}])
    end.

%% Only reachable with an explicit att_opts (e.g. S3 credentials) in
%% Opts: a closed database has no running process to ask for its att_ref,
%% and config is runtime-only (never persisted), so without att_opts here
%% there is nothing to open a backend with -- del_db_dir still removes
%% the local directory either way.
%%
%% resume_fork_sync => false: this store is about to be destroyed
%% immediately below, so resuming a background fork-copy sweep on open
%% would be pure waste -- and, more importantly, skipping it closes one
%% whole path by which destroy/2's own listing snapshot could miss
%% objects a freshly (re)spawned sweep writes afterward, orphaning them in
%% the bucket with no local record left to ever revisit that prefix again.
maybe_destroy_closed_att_store(Name, DbPath, Opts) ->
    case maps:find(att_opts, Opts) of
        error ->
            ok;
        {ok, AttOpts} ->
            AttPath = filename:join(DbPath, "attachments"),
            case barrel_att_store:open(AttPath, AttOpts#{resume_fork_sync => false}) of
                {ok, AttRef} ->
                    destroy_att_store(AttRef, Name, DbPath),
                    barrel_att_store:close(AttRef);
                {error, _} ->
                    ok
            end
    end.

del_db_dir(DbPath) ->
    case file:del_dir_r(DbPath) of
        ok -> ok;
        {error, enoent} -> ok;
        {error, _} = Err -> Err
    end.

%%====================================================================
%% Per-db data_dir index (#3)
%%
%% A database can live in any directory (the `data_dir' option is
%% arbitrary), so once it is closed its files cannot be found from the
%% name alone. We remember `name -> data_dir' in the durable, node-global
%% ?SYSTEM_DB so delete_db/1 can still locate and remove the files. The
%% default data_dir needs no entry; internal dbs (`_' prefix) are skipped
%% so the system db itself never recurses.
%%====================================================================

db_dir_key(Name) -> <<"_dbdir:", Name/binary>>.

register_db_dir(<<"_", _/binary>>, _Opts) ->
    ok;
register_db_dir(Name, Opts) ->
    case maps:get(data_dir, Opts, undefined) of
        undefined ->
            ok;
        DataDir ->
            DirBin = unicode:characters_to_binary(DataDir),
            try put_system_doc(db_dir_key(Name),
                               #{<<"data_dir">> => DirBin}) of
                ok ->
                    barrel_docdb_paths:remember(
                      Name, filename:join(DataDir, binary_to_list(Name)));
                Other ->
                    warn_db_dir(Name, Other)
            catch
                Class:Reason ->
                    warn_db_dir(Name, {Class, Reason})
            end
    end.

warn_db_dir(Name, Reason) ->
    logger:warning("barrel_docdb: could not record data_dir for ~ts: ~p",
                   [Name, Reason]),
    ok.

%% @private Record the data_dir of a database restored without opening
%% it, as create_db/2 records it, so the directory stays claimed.
-spec remember_db_dir(binary(), file:filename_all()) -> ok.
remember_db_dir(Name, DataDir) ->
    register_db_dir(Name, #{data_dir => DataDir}).

%% @private Every remembered `{Name, DbPath}'.
-spec remembered_db_dirs() -> [{binary(), string()}].
remembered_db_dirs() ->
    case system_db_available() of
        true ->
            Prefix = db_dir_key(<<>>),
            Len = byte_size(Prefix),
            try fold_local_docs(?SYSTEM_DB, Prefix,
                                fun(<<_:Len/binary, Name/binary>>, #{<<"data_dir">> := Dir}, Acc) ->
                                        [{Name, filename:join(unicode:characters_to_list(Dir),
                                                              binary_to_list(Name))} | Acc];
                                   (_, _, Acc) -> Acc
                                end, []) of
                {ok, Dirs} -> Dirs;
                _ -> []
            catch
                _:_ -> []
            end;
        false ->
            []
    end.

%% @doc Reserve a directory for the calling process, until it exits or
%% calls release_path/1. No database may be created, opened, restored
%% or branched into it, and no database's directory may contain it.
%% Refused with `{error, {path_in_use, What}}' when a database, a
%% remembered closed database or docdb's own data_dir overlaps it.
-spec reserve_path(file:filename_all()) -> ok | {error, {path_in_use, term()}}.
reserve_path(Path) ->
    barrel_docdb_paths:reserve(Path).

-spec release_path(file:filename_all()) -> ok.
release_path(Path) ->
    barrel_docdb_paths:unreserve(Path).

%% @doc reserve_path/1 for a process that must know when its reservation
%% is lost. The reference is a monitor on the registry process that
%% granted it: a `'DOWN'' for it means the reservation is gone. A refusal
%% or `{error, registry_unavailable}' leaves no monitor behind. A request
%% that times out is cancelled, so the caller holds nothing.
-spec reserve_path_watched(file:filename_all()) ->
    {ok, reference()} | {error, {path_in_use, term()}} | {error, registry_unavailable}.
reserve_path_watched(Path) ->
    reserve_path_watched(Path, 5000).

-spec reserve_path_watched(file:filename_all(), timeout()) ->
    {ok, reference()} | {error, {path_in_use, term()}} | {error, registry_unavailable}.
reserve_path_watched(Path, Timeout) ->
    barrel_docdb_paths_client:reserve_watched(Path, Timeout).

%% @doc Release a reservation made with reserve_path_watched/1,2 and
%% remove its monitor.
-spec release_path_watched(file:filename_all(), reference()) -> ok.
release_path_watched(Path, Watch) ->
    barrel_docdb_paths_client:unreserve_watched(Path, Watch).

%% @doc Who holds the reservation of exactly `Path' at the running
%% registry: a process, the `reserved_paths' setting, or nobody.
-spec path_reservation(file:filename_all()) -> {ok, pid()} | static | none.
path_reservation(Path) ->
    barrel_docdb_paths:reservation(Path).

%% Resolve a closed db's data_dir: explicit option, else the recorded
%% per-db dir, else the global default.
closed_db_data_dir(Name, Opts) ->
    case maps:get(data_dir, Opts, undefined) of
        undefined ->
            case lookup_db_dir(Name) of
                {ok, DataDir} -> DataDir;
                not_found -> default_data_dir()
            end;
        DataDir ->
            DataDir
    end.

lookup_db_dir(Name) ->
    case system_db_available() of
        true ->
            try get_local_doc(?SYSTEM_DB, db_dir_key(Name)) of
                {ok, #{<<"data_dir">> := DirBin}} ->
                    {ok, unicode:characters_to_list(DirBin)};
                _ ->
                    not_found
            catch
                _:_ -> not_found
            end;
        false ->
            not_found
    end.

forget_db_dir(<<"_", _/binary>>) ->
    ok;
forget_db_dir(Name) ->
    %% the record goes first: a closed-directory load started after it
    %% cannot bring the name back, and the registry guards only a load
    %% already running
    _ = case system_db_available() of
        true ->
            try delete_local_doc(?SYSTEM_DB, db_dir_key(Name))
            catch _:_ -> ok
            end;
        false ->
            ok
    end,
    ok = barrel_docdb_paths:forget(Name).

%% True when the ?SYSTEM_DB can be read without materializing it: open,
%% or present on disk (opened on demand). A default-only node that never
%% recorded a per-db dir never creates it.
system_db_available() ->
    case get_db(?SYSTEM_DB) of
        {ok, _} ->
            true;
        {error, {db_failed, _}} ->
            false;
        {error, not_found} ->
            SysPath = filename:join(default_data_dir(),
                                    binary_to_list(?SYSTEM_DB)),
            filelib:is_dir(SysPath) andalso ensure_system_db() =:= ok
    end.

default_data_dir() ->
    application:get_env(barrel_docdb, data_dir, "/tmp/barrel_data").

%% @doc Get database information.
%%
%% Returns metadata about the database including its name, path, and pid.
%%
%% == Example ==
%% ```
%% {ok, Info} = barrel_docdb:db_info(<<"mydb">>),
%% Name = maps:get(name, Info).
%% '''
%%
%% @param Db Database name or pid
%% @returns `{ok, InfoMap}' with database metadata
-spec db_info(binary() | pid()) -> {ok, map()} | {error, term()}.
db_info(Name) when is_binary(Name) ->
    case get_db(Name) of
        {ok, Pid} ->
            barrel_db_server:info(Pid);
        {error, _} = Error ->
            Error
    end;
db_info(Pid) when is_pid(Pid) ->
    barrel_db_server:info(Pid).

%% @doc Get the pid of a database by name.
%%
%% Returns the process identifier for the given database name.
%% Useful for operations that require direct access to the database server.
%%
%% @param Name Database name
%% @returns `{ok, Pid}' if database exists, `{error, not_found}' otherwise
-spec db_pid(binary()) -> {ok, pid()} | {error, not_found | {db_failed, term()}}.
db_pid(Name) when is_binary(Name) ->
    get_db(Name).

%% @doc List all open databases.
%%
%% Returns the names of all currently open databases.
%%
%% == Example ==
%% ```
%% DbNames = barrel_docdb:list_dbs().
%% %% Returns [<<"db1">>, <<"db2">>, ...]
%% '''
%%
%% @returns List of database names
-spec list_dbs() -> [binary()].
list_dbs() ->
    lists:filtermap(
        fun({Key, Value}) ->
            case Key of
                {barrel_db, Name} when is_pid(Value), is_binary(Name) ->
                    case is_process_alive(Value) of
                        true -> {true, Name};
                        false -> false
                    end;
                _ -> false
            end
        end,
        persistent_term:get()
    ).

%%====================================================================
%% Document CRUD
%%====================================================================

%% @doc Create or update a document.
%%
%% Stores a document in the database. If the document has an `<<"id">>'
%% key, that ID is used; otherwise, a unique ID is generated.
%%
%% For updates, the document must include the current `<<"_rev">>' value.
%% This ensures optimistic concurrency control.
%%
%% == Example ==
%% ```
%% %% Create a new document
%% {ok, Result} = barrel_docdb:put_doc(<<"mydb">>, #{
%%     <<"type">> => <<"user">>,
%%     <<"name">> => <<"Alice">>
%% }),
%% DocId = maps:get(<<"id">>, Result),
%% Rev = maps:get(<<"rev">>, Result).
%% '''
%%
%% @param Db Database name or pid
%% @param Doc Document map to store
%% @returns `{ok, #{<<"id">> => DocId, <<"rev">> => Rev, <<"ok">> => true}}'
%% @see put_doc/3
-spec put_doc(binary() | pid(), map()) -> {ok, map()} | {error, term()}.
put_doc(Db, Doc) ->
    put_doc(Db, Doc, #{}).

%% @doc Create or update a document with options.
%%
%% Same as `put_doc/2' but accepts additional options.
%%
%% == Options ==
%% <ul>
%% <li>`sync' - If `true', the write is synced to disk before the call
%% returns (default: false)</li>
%% <li>`replicate => sync' - Wait for document to reach replicas before returning</li>
%% <li>`wait_for => [Target]' - List of targets to wait for (requires replicate => sync)</li>
%% </ul>
%%
%% Concurrent writes to one database share a batch and a sync. The call
%% returns once the batch holding its write is written, and synced when
%% `sync' is set.
%%
%% == Example ==
%% ```
%% %% Sync write - wait for document to reach nodeC
%% {ok, _} = barrel_docdb:put_doc(<<"mydb">>, Doc, #{
%%     replicate => sync,
%%     wait_for => [<<"http://nodeC:8080/db/mydb">>]
%% }).
%% '''
%%
%% @param Db Database name or pid
%% @param Doc Document map to store
%% @param Opts Options map
%% @returns `{ok, #{<<"id">> => DocId, <<"rev">> => Rev, <<"ok">> => true}}'
-spec put_doc(binary() | pid(), map(), map()) -> {ok, map()} | {error, term()}.
put_doc(Db, Doc, Opts) ->
    DbName = db_name(Db),
    Start = erlang:monotonic_time(millisecond),
    %% Write document locally first
    Result = with_writer(Db, fun(Pid) ->
        barrel_db_server:put_doc(Pid, DbName, Doc, Opts)
    end),
    %% Record metrics
    Duration = erlang:monotonic_time(millisecond) - Start,
    barrel_metrics:inc_doc_ops(DbName, put),
    barrel_metrics:observe_doc_latency(DbName, put, Duration),
    %% Handle sync replication if requested
    case {Result, maps:get(replicate, Opts, async)} of
        {{ok, WriteResult}, sync} ->
            WaitFor = maps:get(wait_for, Opts, []),
            ResultDocId = maps:get(<<"id">>, WriteResult),
            Rev = maps:get(<<"rev">>, WriteResult),
            case wait_for_sync_replication(ResultDocId, Rev, WaitFor) of
                ok -> Result;
                {error, SyncReason} -> {error, {sync_replication_failed, SyncReason}}
            end;
        _ ->
            Result
    end.

%% @doc Wait for a document revision to reach all specified targets
-spec wait_for_sync_replication(binary(), binary(), [binary() | map()]) ->
    ok | {error, term()}.
wait_for_sync_replication(_DocId, _Rev, []) ->
    ok;
wait_for_sync_replication(DocId, Rev, Targets) ->
    wait_for_sync_replication(DocId, Rev, Targets, 10, 500).

wait_for_sync_replication(_DocId, _Rev, _Targets, 0, _Delay) ->
    {error, timeout};
wait_for_sync_replication(DocId, Rev, Targets, Retries, Delay) ->
    %% Check if doc with revision exists at all targets
    Results = lists:map(
        fun(Target) ->
            Transport = get_transport_for_target(Target),
            case Transport:get_doc(Target, DocId, #{}) of
                {ok, _Doc, #{version := TargetRev}} when TargetRev =:= Rev -> ok;
                {ok, _, _} -> revision_mismatch;
                {error, not_found} -> not_found;
                {error, _} -> error
            end
        end,
        Targets
    ),
    case lists:all(fun(R) -> R =:= ok end, Results) of
        true ->
            ok;
        false ->
            timer:sleep(Delay),
            wait_for_sync_replication(DocId, Rev, Targets, Retries - 1, Delay)
    end.

%% @doc Get transport module for a target
get_transport_for_target(Target) when is_binary(Target) ->
    barrel_rep_transport_local;
get_transport_for_target(#{url := _} = Target) ->
    error({http_transport_removed, Target});
get_transport_for_target(_) ->
    barrel_rep_transport_local.

%% @doc Put multiple documents in a single batch.
%%
%% Efficiently writes multiple documents in a single RocksDB batch operation.
%% This is significantly faster than calling put_doc multiple times when
%% inserting many documents.
%%
%% == Example ==
%% ```
%% Docs = [
%%     #{<<"id">> => <<"doc1">>, <<"name">> => <<"Alice">>},
%%     #{<<"id">> => <<"doc2">>, <<"name">> => <<"Bob">>},
%%     #{<<"id">> => <<"doc3">>, <<"name">> => <<"Charlie">>}
%% ],
%% Results = barrel_docdb:put_docs(<<"mydb">>, Docs),
%% %% Results = [{ok, #{...}}, {ok, #{...}}, {ok, #{...}}]
%% '''
%%
%% @param Db Database name or pid
%% @param Docs List of document maps to store
%% @returns List of `{ok, Result}' or `{error, Reason}' in same order as input
%% @see put_docs/3
-spec put_docs(binary() | pid(), [map() | {map(), map()}]) ->
    [{ok, map()} | {error, term()}].
put_docs(Db, Docs) ->
    put_docs(Db, Docs, #{}).

%% @doc Put multiple documents with options.
%%
%% == Options ==
%% <ul>
%%   <li>`sync' - If `true', sync to disk before returning (default: false)</li>
%%   <li>any `put_doc/3' option (`outbox', `return_hlc', ...), applied to
%%   every document</li>
%% </ul>
%%
%% An entry of `Docs' may be `{Doc, DocOpts}' to give that document its
%% own `outbox' tags (they replace the call's) and `sync' flag. The
%% documents of one call are written in one batch, so the batch is synced
%% when the call or any of its documents asks for `sync', and every
%% document is answered after that sync. A `DocOpts' with another key
%% answers `{error, {invalid_doc_opts, DocOpts}}' for that document.
%%
%% ```
%% [{ok, _}, {ok, _}] = barrel_docdb:put_docs(Db, [
%%     {Block, #{outbox => [<<"blocks">>], sync => true}},
%%     Record
%% ]).
%% '''
%%
%% A document whose id already appears earlier in `Docs' is written after
%% that earlier one, like a separate call: without its `_rev' it answers
%% `{error, conflict}'.
%%
%% @param Db Database name or pid
%% @param Docs List of documents, or `{Doc, DocOpts}' pairs
%% @param Opts Options map
%% @returns List of `{ok, Result}' or `{error, Reason}' in same order as input
-spec put_docs(binary() | pid(), [map() | {map(), map()}], map()) ->
    [{ok, map()} | {error, term()}].
put_docs(Db, Docs, Opts) ->
    DbName = db_name(Db),
    ExtraAttrs = #{<<"db.batch_size">> => length(Docs)},
    barrel_trace:with_db_span(put_batch, DbName, ExtraAttrs, fun() ->
        with_writer(Db, fun(Pid) ->
            barrel_db_server:put_docs(Pid, DbName, Docs, Opts)
        end)
    end).

%% @doc Get a document by ID.
%%
%% Retrieves a document from the database. Returns `{error, not_found}'
%% if the document doesn't exist or has been deleted.
%%
%% == Example ==
%% ```
%% {ok, Doc} = barrel_docdb:get_doc(<<"mydb">>, <<"doc1">>),
%% Name = maps:get(<<"name">>, Doc).
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @returns `{ok, Document}' or `{error, not_found}'
%% @see get_doc/3
-spec get_doc(binary() | pid(), binary()) -> {ok, map()} | {error, term()}.
get_doc(Db, DocId) ->
    get_doc(Db, DocId, #{}).

%% @doc Get a document with options.
%%
%% Retrieves a document with additional options.
%%
%% == Options ==
%% <ul>
%%   <li>`include_deleted' - If `true', returns deleted documents</li>
%%   <li>`rev' - Specific revision to retrieve</li>
%% </ul>
%%
%% == Example ==
%% ```
%% %% Get a deleted document
%% {ok, Doc} = barrel_docdb:get_doc(<<"mydb">>, <<"doc1">>, #{
%%     include_deleted => true
%% }).
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param Opts Options map. When `raw_body => true', returns `{ok, CborBin, Meta}'
%% @returns `{ok, Document}' or `{ok, CborBin, Meta}' or `{error, not_found}'
-spec get_doc(binary() | pid(), binary(), map()) -> {ok, map()} | {ok, binary(), map()} | {error, term()}.
get_doc(Db, DocId, Opts) ->
    DbName = db_name(Db),
    Start = erlang:monotonic_time(millisecond),
    %% Point reads run in the caller's process against a snapshot when the
    %% store ref is available; they must not serialize behind the writer.
    Result = case reader_store(Db) of
        {ok, StoreRef} ->
            barrel_docdb_reader:get_doc(StoreRef, Db, DocId, Opts);
        undefined ->
            with_db(Db, fun(Pid) ->
                barrel_db_server:get_doc(Pid, DocId, Opts)
            end)
    end,
    Duration = erlang:monotonic_time(millisecond) - Start,
    barrel_metrics:inc_doc_ops(DbName, get),
    barrel_metrics:observe_doc_latency(DbName, get, Duration),
    Result.

%% @doc Get multiple documents by ID (batch read).
%%
%% Efficiently fetches multiple documents in a single operation using
%% RocksDB's multi_get for improved performance over sequential reads.
%%
%% == Example ==
%% ```
%% Results = barrel_docdb:get_docs(<<"mydb">>, [<<"doc1">>, <<"doc2">>, <<"doc3">>]),
%% %% Results = [{ok, Doc1}, {ok, Doc2}, {error, not_found}]
%% '''
%%
%% @param Db Database name or pid
%% @param DocIds List of document IDs
%% @returns List of `{ok, Document}' or `{error, not_found}' in same order as input
%% @see get_docs/3
-spec get_docs(binary() | pid(), [binary()]) ->
    [{ok, map()} | {error, term()}] | {error, term()}.
get_docs(Db, DocIds) ->
    get_docs(Db, DocIds, #{}).

%% @doc Get multiple documents with options (batch read).
%%
%% == Options ==
%% <ul>
%%   <li>`include_deleted' - If true, include deleted documents</li>
%% </ul>
%%
%% @param Db Database name or pid
%% @param DocIds List of document IDs
%% @param Opts Options map
%% @returns List of `{ok, Document}' or `{error, not_found}' in same order as input
-spec get_docs(binary() | pid(), [binary()], map()) ->
    [{ok, map()} | {error, term()}] | {error, term()}.
get_docs(Db, DocIds, Opts) ->
    DbName = db_name(Db),
    ExtraAttrs = #{<<"db.batch_size">> => length(DocIds)},
    barrel_trace:with_db_span(get_batch, DbName, ExtraAttrs, fun() ->
        case reader_store(Db) of
            {ok, StoreRef} ->
                barrel_docdb_reader:get_docs(StoreRef, Db, DocIds, Opts);
            undefined ->
                with_db(Db, fun(Pid) ->
                    barrel_db_server:get_docs(Pid, DocIds, Opts)
                end)
        end
    end).

%% @doc Delete a document.
%%
%% Marks a document as deleted. The document's revision history is
%% preserved for conflict resolution and replication.
%%
%% == Example ==
%% ```
%% {ok, Result} = barrel_docdb:delete_doc(<<"mydb">>, <<"doc1">>).
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @returns `{ok, #{<<"id">> => DocId, <<"rev">> => NewRev, <<"ok">> => true}}'
%% @see delete_doc/3
-spec delete_doc(binary() | pid(), binary()) -> {ok, map()} | {error, term()}.
delete_doc(Db, DocId) ->
    delete_doc(Db, DocId, #{}).

%% @doc Delete a document with options.
%%
%% == Options ==
%% <ul>
%%   <li>`rev' - Expected current revision (for conflict detection)</li>
%% </ul>
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param Opts Options map
%% @returns `{ok, #{<<"id">> => DocId, <<"rev">> => NewRev, <<"ok">> => true}}'
-spec delete_doc(binary() | pid(), binary(), map()) -> {ok, map()} | {error, term()}.
delete_doc(Db, DocId, Opts) ->
    DbName = db_name(Db),
    Start = erlang:monotonic_time(millisecond),
    Result = with_writer(Db, fun(Pid) ->
        barrel_db_server:delete_doc(Pid, DocId, Opts)
    end),
    Duration = erlang:monotonic_time(millisecond) - Start,
    barrel_metrics:inc_doc_ops(DbName, delete),
    barrel_metrics:observe_doc_latency(DbName, delete, Duration),
    Result.

%% @doc Fold over all documents in the database.
%%
%% Iterates over all non-deleted documents, calling the provided function
%% for each document. The function receives the document and an accumulator.
%%
%% == Callback Return Values ==
%% <ul>
%%   <li>`{ok, NewAcc}' - Continue with new accumulator</li>
%%   <li>`{stop, FinalAcc}' - Stop iteration with final accumulator</li>
%%   <li>`stop' - Stop iteration with current accumulator</li>
%% </ul>
%%
%% == Example ==
%% ```
%% %% Count all documents
%% {ok, Count} = barrel_docdb:fold_docs(<<"mydb">>,
%%     fun(_Doc, Acc) -> {ok, Acc + 1} end,
%%     0
%% ).
%% '''
%%
%% @param Db Database name or pid
%% @param Fun Callback function `fun((Doc, Acc) -> {ok, Acc} | {stop, Acc} | stop)'
%% @param Acc Initial accumulator value
%% @returns `{ok, FinalAcc}'
-spec fold_docs(binary() | pid(), fun((map(), term()) -> {ok, term()} | {stop, term()} | stop), term()) ->
    {ok, term()}.
fold_docs(Db, Fun, Acc) ->
    fold_docs(Db, Fun, Acc, #{}).

%% @doc Fold over all documents with options.
%%
%% Same as fold_docs/3 but accepts an options map.
%%
%% == Options ==
%% - `include_deleted': boolean() - include deleted documents (default: false)
%%
%% @param Db Database name or pid
%% @param Fun Callback function `fun((Doc, Acc) -> {ok, Acc} | {stop, Acc} | stop)'
%% @param Acc Initial accumulator value
%% @param Opts Options map
%% @returns `{ok, FinalAcc}'
-spec fold_docs(binary() | pid(), fun((map(), term()) -> {ok, term()} | {stop, term()} | stop), term(), map()) ->
    {ok, term()}.
fold_docs(Db, Fun, Acc, Opts) when is_map(Opts) ->
    DbName = db_name(Db),
    barrel_trace:with_db_span(fold, DbName, fun() ->
        %% Fold in the caller's process against a snapshot when the store
        %% ref is available, so it never blocks the writer loop and a
        %% prefix scan stays range-bounded. Fall back to the server only
        %% when the store ref is not published (e.g. mid-open).
        case reader_store(Db) of
            {ok, StoreRef} ->
                barrel_docdb_reader:fold_docs(StoreRef, Db, Fun, Acc, Opts);
            undefined ->
                with_db(Db, fun(Pid) ->
                    barrel_db_server:fold_docs(Pid, Fun, Acc, Opts)
                end)
        end
    end).

%% @doc Get list of conflicting revisions for a document.
%%
%% Returns the list of revision IDs that are in conflict with the current
%% winning revision. An empty list means no conflicts.
%%
%% == Example ==
%% ```
%% {ok, Conflicts} = barrel_docdb:get_conflicts(<<"mydb">>, <<"doc1">>).
%% %% Conflicts = [<<"2-abc">>, <<"2-def">>]
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @returns `{ok, [RevId]}' or `{error, not_found}'
-spec get_conflicts(binary() | pid(), binary()) -> {ok, [binary()]} | {error, term()}.
get_conflicts(Db, DocId) ->
    with_db(Db, fun(Pid) ->
        barrel_db_server:get_conflicts(Pid, DocId)
    end).

%% @doc Resolve a document conflict with a new version that replaces
%% the versions you read.
%%
%% Pass the versions you read: the `_observed' list of a read with
%% `conflicts => true'. Only those are replaced, so a version that
%% arrived after your read stays as a conflict.
%% ```
%% {ok, #{<<"_observed">> := Seen}} =
%%     barrel_docdb:get_doc(<<"mydb">>, <<"doc1">>, #{conflicts => true}),
%% {ok, _} = barrel_docdb:resolve_conflict(<<"mydb">>, <<"doc1">>, Seen,
%%                                         {merge, #{<<"v">> => 42}}).
%% '''
%% `{choose, Token}' keeps that version's body (and its deleted flag),
%% `{merge, Body}' writes a new body, `delete' resolves to a delete.
%%
%% Passing the winner's `_rev' instead of a list is the older form: it
%% replaces every current version, including one that arrived after
%% your read.
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param Observed The tokens read, or the winner's `_rev'
%% @param Resolution `{choose, Token}', `{merge, Body}' or `delete'
%% @returns `{ok, #{id, rev, conflicts_resolved}}' or `{error, Reason}'
-spec resolve_conflict(binary() | pid(), binary(), binary() | [binary()],
                       {choose, binary()} | {merge, map()} | delete) ->
    {ok, map()} | {error, term()}.
resolve_conflict(Db, DocId, BaseRev, Resolution) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:resolve_conflict(Pid, DocId, BaseRev, Resolution)
    end).

%%====================================================================
%% Attachments
%%====================================================================

%% @doc Attach binary data to a document.
%%
%% Stores a binary attachment associated with a document. Attachments
%% are stored in a separate BlobDB-enabled RocksDB instance optimized
%% for large binary data.
%%
%% == Example ==
%% ```
%% Data = <<"Hello, World!">>,
%% {ok, Info} = barrel_docdb:put_attachment(<<"mydb">>, <<"doc1">>,
%%     <<"greeting.txt">>, Data).
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param AttName Attachment name
%% @param Data Binary data to store
%% @returns `{ok, AttachmentInfo}'
-spec put_attachment(binary() | pid(), binary(), binary(), binary()) ->
    {ok, map()} | {error, term()}.
put_attachment(Db, DocId, AttName, Data) ->
    put_attachment(Db, DocId, AttName, Data, #{}).

%% @doc Store an attachment with options: sync, content_type,
%% origin_hlc (replicated writes; the last-write-wins guard may answer
%% {ok, ignored}) and expected_digest (verified before commit).
-spec put_attachment(binary() | pid(), binary(), binary(), binary(),
                     map()) ->
    {ok, map()} | {ok, ignored} | {error, term()}.
put_attachment(Db, DocId, AttName, Data, Opts) ->
    with_att_write(Db, fun(AttRef, DbName) ->
        barrel_att:put_attachment(AttRef, DbName, DocId, AttName, Data, Opts)
    end).

%% @doc Retrieve an attachment.
%%
%% Gets the binary data of an attachment.
%%
%% == Example ==
%% ```
%% {ok, Data} = barrel_docdb:get_attachment(<<"mydb">>, <<"doc1">>,
%%     <<"greeting.txt">>).
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param AttName Attachment name
%% @returns `{ok, BinaryData}' or `{error, not_found}'
-spec get_attachment(binary() | pid(), binary(), binary()) ->
    {ok, binary()} | {error, term()}.
get_attachment(Db, DocId, AttName) ->
    with_att(Db, fun(AttRef, DbName) ->
        barrel_att:get_attachment(AttRef, DbName, DocId, AttName)
    end).

%% @doc Delete an attachment.
%%
%% Removes an attachment from a document.
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param AttName Attachment name
%% @returns `ok' or `{error, not_found}'
-spec delete_attachment(binary() | pid(), binary(), binary()) -> ok | {error, term()}.
delete_attachment(Db, DocId, AttName) ->
    with_att_write(Db, fun(AttRef, DbName) ->
        barrel_att:delete_attachment(AttRef, DbName, DocId, AttName)
    end).

%% @doc Delete an attachment with options (origin_hlc for replicated
%% deletes: last-write-wins guarded, lands a tombstone).
-spec delete_attachment(binary() | pid(), binary(), binary(), map()) ->
    ok | {error, term()}.
delete_attachment(Db, DocId, AttName, Opts) ->
    with_att_write(Db, fun(AttRef, DbName) ->
        barrel_att_store:delete(AttRef, DbName, DocId, AttName, Opts)
    end).

%% @doc List all attachments for a document.
%%
%% Returns the names of all attachments associated with a document.
%%
%% == Example ==
%% ```
%% AttNames = barrel_docdb:list_attachments(<<"mydb">>, <<"doc1">>).
%% %% Returns [<<"file1.txt">>, <<"image.png">>]
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @returns List of attachment names
-spec list_attachments(binary() | pid(), binary()) -> [binary()].
list_attachments(Db, DocId) ->
    with_att(Db, fun(AttRef, DbName) ->
        barrel_att:list_attachments(AttRef, DbName, DocId)
    end).

%% @doc Get attachment metadata without reading the data.
%%
%% Useful for checking attachment size, content type, etc. before downloading.
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param AttName Attachment name
%% @returns `{ok, AttInfo}' or `{error, not_found}'
-spec get_attachment_info(binary() | pid(), binary(), binary()) ->
    {ok, map()} | {error, term()}.
get_attachment_info(Db, DocId, AttName) ->
    with_att(Db, fun(AttRef, DbName) ->
        barrel_att_store:get_info(AttRef, DbName, DocId, AttName)
    end).

%%====================================================================
%% Attachment Streaming API
%%====================================================================

%% @doc Attachment feed entries since an HLC (exclusive), in write
%% order. One entry per attachment: op put or delete, digest, length,
%% content_type, seq (feed HLC) and origin (the LWW timestamp).
%% Options: limit, filter (a replication filter: paths, query or
%% channel; puts pass when their document does, deletes always pass).
%% A filtered page can be empty while its last seq moves on.
-spec att_changes(binary() | pid(), barrel_hlc:timestamp() | first) ->
    {ok, [map()], barrel_hlc:timestamp() | first} | {error, term()}.
att_changes(Db, Since) ->
    att_changes(Db, Since, #{}).

-spec att_changes(binary() | pid(), barrel_hlc:timestamp() | first,
                  map()) ->
    {ok, [map()], barrel_hlc:timestamp() | first} | {error, term()}.
att_changes(Db, Since, Opts) ->
    Filter = maps:get(filter, Opts, #{}),
    Page = with_att(Db, fun(AttRef, DbName) ->
        case barrel_att_store:supports_sync(AttRef) of
            true -> barrel_att_store:att_changes(AttRef, DbName, Since,
                                                 maps:remove(filter, Opts));
            false -> {error, att_sync_unsupported}
        end
    end),
    case Page of
        {ok, Entries, LastSeq} when map_size(Filter) > 0 ->
            filter_att_entries(Db, Filter, Entries, LastSeq);
        Other ->
            Other
    end.

filter_att_entries(Db, Filter, Entries, LastSeq) ->
    Ids = lists:usort([Id || #{op := put, id := Id} <- Entries]),
    case filter_doc_ids(Db, Filter, Ids) of
        {ok, Passing} ->
            Keep = sets:from_list(Passing, [{version, 2}]),
            {ok, [E || #{op := Op, id := Id} = E <- Entries,
                       Op =:= delete orelse sets:is_element(Id, Keep)],
             LastSeq};
        {error, _} = Error ->
            Error
    end.

filter_doc_ids(Db, Filter, Ids) ->
    with_db(Db, fun(Pid) ->
        {ok, StoreRef} = barrel_db_server:get_store_ref(Pid),
        {ok, #{name := DbName}} = barrel_db_server:info(Pid),
        barrel_changes:filter_doc_ids(StoreRef, DbName, Filter, Ids)
    end).

%% @doc Oldest HLC the attachment feed is complete from (undefined
%% when never swept or when the backend has no feed).
-spec att_floor(binary() | pid()) ->
    barrel_hlc:timestamp() | undefined | {error, term()}.
att_floor(Db) ->
    with_att(Db, fun(AttRef, DbName) ->
        case barrel_att_store:supports_sync(AttRef) of
            true -> barrel_att_store:att_floor(AttRef, DbName);
            false -> undefined
        end
    end).

%% @doc Which offered attachments does this database still need?
%% Entries carrying an `origin' are compared under last-write-wins:
%% `have' when this database already covers the offered state, `touch'
%% when it holds the same bytes under an older origin (see
%% touch_attachment/4), `missing' otherwise. Entries without an origin
%% are compared by digest only.
-spec diff_attachments(binary() | pid(),
                       [#{id := binary(), name := binary(),
                          digest := binary(), origin => term()}]) ->
    {ok, [#{id := binary(), name := binary(),
            status := have | missing | touch}]} | {error, term()}.
diff_attachments(Db, Entries) ->
    diff_attachments(Db, Entries, #{touch => true}).

%% @doc diff_attachments/2; `touch => false' answers `missing' where it
%% would answer `touch' (a caller that cannot touch).
-spec diff_attachments(binary() | pid(), [map()], map()) ->
    {ok, [map()]} | {error, term()}.
diff_attachments(Db, Entries, Opts) ->
    with_att(Db, fun(AttRef, DbName) ->
        Touch = maps:get(touch, Opts, false)
            andalso barrel_att_store:supports_touch(AttRef),
        {ok, [begin
                  #{id := Id, name := Name} = Entry,
                  #{id => Id, name => Name,
                    status => att_status(AttRef, DbName, Entry, Touch)}
              end || Entry <- Entries]}
    end).

att_status(AttRef, DbName, #{id := Id, name := Name, digest := Digest,
                             origin := Origin}, Touch) ->
    case barrel_att_store:att_state(AttRef, DbName, Id, Name) of
        {ok, #{origin := StoredOrigin, digest := StoredDigest, op := Op}} ->
            case barrel_att_feed:lww(StoredOrigin, StoredDigest, Origin,
                                     Digest) of
                ignored -> have;
                apply when Op =:= put, StoredDigest =:= Digest ->
                    same_bytes(Touch);
                apply -> missing
            end;
        not_found ->
            missing;
        unsupported ->
            digest_status(AttRef, DbName, Id, Name, Digest)
    end;
att_status(AttRef, DbName, #{id := Id, name := Name, digest := Digest},
           _Touch) ->
    digest_status(AttRef, DbName, Id, Name, Digest).

same_bytes(true) -> touch;
same_bytes(false) -> missing.

digest_status(AttRef, DbName, Id, Name, Digest) ->
    case barrel_att_store:get_info(AttRef, DbName, Id, Name) of
        {ok, #{digest := Digest}} -> have;
        _ -> missing
    end.

%% @doc Record a replicated state whose bytes this database already
%% holds: Opts carries `origin_hlc' and `digest'. Answers `{ok, touched}',
%% `{ok, ignored}' (a newer state is stored) or `{error, bytes_needed}'
%% when the stored bytes differ.
-spec touch_attachment(binary() | pid(), binary(), binary(), map()) ->
    {ok, touched | ignored} | {error, term()}.
touch_attachment(Db, DocId, AttName, Opts) ->
    with_att_write(Db, fun(AttRef, DbName) ->
        case barrel_att_store:touch(AttRef, DbName, DocId, AttName, Opts) of
            {error, unsupported} -> {error, bytes_needed};
            Other -> Other
        end
    end).

%% @doc Current state of one attachment in the feed index: `origin',
%% `op' (put or delete), `digest', `length', `content_type'.
-spec att_state(binary() | pid(), binary(), binary()) ->
    {ok, map()} | {error, not_found | unsupported | term()}.
att_state(Db, DocId, AttName) ->
    with_att(Db, fun(AttRef, DbName) ->
        case barrel_att_store:att_state(AttRef, DbName, DocId, AttName) of
            {ok, State} -> {ok, (maps:remove(seq, State))#{id => DocId,
                                                          name => AttName}};
            not_found -> {error, not_found};
            unsupported -> {error, unsupported}
        end
    end).

%% @doc Current feed index entries of the given documents' attachments
%% (deletes included), shaped like att_changes/3 entries.
-spec att_list(binary() | pid(), [binary()]) ->
    {ok, [map()]} | {error, term()}.
att_list(Db, DocIds) ->
    with_att(Db, fun(AttRef, DbName) ->
        att_list_docs(AttRef, DbName, DocIds, [])
    end).

att_list_docs(_AttRef, _DbName, [], Acc) ->
    {ok, lists:append(lists:reverse(Acc))};
att_list_docs(AttRef, DbName, [DocId | Rest], Acc) ->
    case barrel_att_store:att_list(AttRef, DbName, DocId) of
        {ok, Entries} -> att_list_docs(AttRef, DbName, Rest, [Entries | Acc]);
        {error, _} = Error -> Error
    end.

%% @doc Make every acknowledged attachment write of this database
%% durable. `{error, unsupported}' for a backend that cannot.
-spec flush_attachments(binary() | pid()) -> ok | {error, term()}.
flush_attachments(Db) ->
    with_att(Db, fun(AttRef, _DbName) -> barrel_att_store:flush(AttRef) end).

%% @doc What this database's attachment replication supports:
%% `flush' (flush_attachments/1) and `filter' (filtered att_changes/3).
-spec att_capabilities(binary() | pid()) -> {ok, map()} | {error, term()}.
att_capabilities(Db) ->
    with_att(Db, fun(AttRef, _DbName) ->
        {ok, #{flush => barrel_att_store:supports_flush(AttRef),
               filter => true}}
    end).

%% @doc Maintenance: synthesize feed rows for attachments written
%% before the feed existed (they do not sync otherwise). Rebuilt rows
%% carry the minimum origin, so any real write wins over them.
-spec rebuild_attachment_feed(binary() | pid()) ->
    {ok, map()} | {error, term()}.
rebuild_attachment_feed(Db) ->
    with_att_write(Db, fun(AttRef, DbName) ->
        barrel_att_store:rebuild_feed(AttRef, DbName)
    end).

%% @doc Open a stream for reading an attachment in chunks.
%%
%% For large attachments, use streaming to avoid loading the entire
%% attachment into memory at once.
%%
%% == Example ==
%% ```
%% {ok, Stream} = barrel_docdb:open_attachment_stream(<<"mydb">>, <<"doc1">>, <<"large.bin">>),
%% stream_to_file(Stream, File).
%%
%% stream_to_file(Stream, File) ->
%%     case barrel_docdb:read_attachment_chunk(Stream) of
%%         {ok, Chunk, Stream2} ->
%%             file:write(File, Chunk),
%%             stream_to_file(Stream2, File);
%%         eof ->
%%             ok
%%     end.
%% '''
%%
%% The stream reads one consistent version, even while the attachment
%% is overwritten or deleted. Close it when you stop before `eof': an
%% open stream holds a store snapshot. Once the database's writer
%% restarts, reads return `{error, db_restarted}'.
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param AttName Attachment name
%% @returns `{ok, Stream}' or `{error, not_found}'
-spec open_attachment_stream(binary() | pid(), binary(), binary()) ->
    {ok, map()} | {error, term()}.
open_attachment_stream(Db, DocId, AttName) ->
    with_att(Db, fun(AttRef, DbName) ->
        barrel_att_store:get_stream(AttRef, DbName, DocId, AttName)
    end).

%% @doc Open a stream over a byte range of an attachment.
%%
%% `Opts' takes `offset' (default 0) and `length' (default `infinity').
%% The stream yields only bytes inside the range and ends with `eof'
%% once `length' bytes have been returned. The default blob backend
%% seeks to the chunk holding `offset' without reading earlier chunks.
-spec open_attachment_stream(binary() | pid(), binary(), binary(), map()) ->
    {ok, map()} | {error, term()}.
open_attachment_stream(Db, DocId, AttName, Opts) ->
    with_att(Db, fun(AttRef, DbName) ->
        barrel_att_store:get_stream(AttRef, DbName, DocId, AttName, Opts)
    end).

%% @doc Read `Length' bytes of an attachment starting at `Offset'.
%%
%% Returns fewer bytes when the range runs past the end of the
%% attachment, and `<<>>' when `Offset' is at or beyond it.
-spec read_attachment_range(binary() | pid(), binary(), binary(),
                            non_neg_integer(), non_neg_integer()) ->
    {ok, binary()} | {error, term()}.
read_attachment_range(Db, DocId, AttName, Offset, Length) ->
    case open_attachment_stream(Db, DocId, AttName,
                                #{offset => Offset, length => Length}) of
        {ok, Stream} -> collect_range(Stream, []);
        {error, _} = Error -> Error
    end.

collect_range(Stream, Acc) ->
    case read_attachment_chunk(Stream) of
        {ok, Chunk, Stream2} ->
            collect_range(Stream2, [Chunk | Acc]);
        eof ->
            close_attachment_stream(Stream),
            {ok, iolist_to_binary(lists:reverse(Acc))};
        {error, _} = Error ->
            close_attachment_stream(Stream),
            Error
    end.

%% @doc Read the next chunk from an attachment stream.
%%
%% @param Stream The stream returned by open_attachment_stream/3
%% @returns `{ok, Chunk, NewStream}' or `eof'
-spec read_attachment_chunk(map()) -> {ok, binary(), map()} | eof | {error, term()}.
read_attachment_chunk(Stream) ->
    barrel_att_store:read_chunk(Stream).

%% @doc Close an attachment stream.
%%
%% @param Stream The stream to close
%% @returns ok
-spec close_attachment_stream(map()) -> ok.
close_attachment_stream(Stream) ->
    barrel_att_store:close_stream(Stream).

%% @doc Open a stream for writing an attachment in chunks.
%%
%% For large attachments, use streaming to avoid loading the entire
%% attachment into memory at once.
%%
%% == Example ==
%% ```
%% {ok, Writer} = barrel_docdb:open_attachment_writer(<<"mydb">>, <<"doc1">>,
%%                                                    <<"large.bin">>, <<"application/octet-stream">>),
%% {ok, Writer2} = barrel_docdb:write_attachment_chunk(Writer, Chunk1),
%% {ok, Writer3} = barrel_docdb:write_attachment_chunk(Writer2, Chunk2),
%% {ok, AttInfo} = barrel_docdb:finish_attachment_writer(Writer3).
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Document ID
%% @param AttName Attachment name
%% @param ContentType MIME content type
%% @returns `{ok, Writer}'
-spec open_attachment_writer(binary() | pid(), binary(), binary(), binary()) ->
    {ok, map()} | {error, term()}.
open_attachment_writer(Db, DocId, AttName, ContentType) ->
    open_attachment_writer(Db, DocId, AttName, ContentType, #{}).

%% @doc Open an attachment writer with options (origin_hlc,
%% expected_digest: both checked at finish before anything commits).
-spec open_attachment_writer(binary() | pid(), binary(), binary(),
                             binary(), map()) ->
    {ok, map()} | {error, term()}.
open_attachment_writer(Db, DocId, AttName, ContentType, Opts) ->
    with_att_write(Db, fun(AttRef, DbName) ->
        barrel_att_store:put_stream(AttRef, DbName, DocId, AttName,
                                    ContentType, Opts)
    end).

%% @doc Write a chunk of data to an attachment writer.
%%
%% @param Writer The writer returned by open_attachment_writer/4
%% @param Data Binary data to write
%% @returns `{ok, NewWriter}'
-spec write_attachment_chunk(map(), binary()) -> {ok, map()} | {error, term()}.
write_attachment_chunk(Writer, Data) ->
    barrel_att_store:write_chunk(Writer, Data).

%% @doc Finish writing an attachment and store metadata.
%%
%% @param Writer The writer to finish
%% @returns `{ok, AttInfo}', `{ok, ignored}' when the write lost
%% the last-write-wins race against a newer origin, `{error,
%% db_restarted}' when the database restarted since the writer opened
%% (nothing is published), or `{error, upload_expired}' when the upload
%% outlived the `att_upload_timeout' database option
-spec finish_attachment_writer(map()) ->
    {ok, map()} | {ok, ignored} | {error, term()}.
finish_attachment_writer(Writer) ->
    barrel_att_store:finish_stream(Writer).

%% @doc Abort an attachment writer and clean up partial data.
%%
%% Use this to clean up when an upload fails or is cancelled before
%% finish_attachment_writer/1 is called.
%%
%% @param Writer The writer to abort
%% @returns `ok'
-spec abort_attachment_writer(map()) -> ok.
abort_attachment_writer(Writer) ->
    barrel_att_store:abort_stream(Writer).

%%====================================================================
%% Query
%%====================================================================

%% @doc Find documents matching a query specification.
%%
%% Executes a declarative query against the path index. All document
%% paths are automatically indexed, enabling ad-hoc queries without
%% predefined views.
%%
%% Note: top-level fields whose key begins with `_' (e.g. `&lt;&lt;"_meta"&gt;&gt;') are
%% reserved metadata. They are stripped before storage and are neither
%% persisted nor indexed, so they cannot be queried. Use a non-`_' top-level
%% namespace for application data.
%%
%% == Query Specification ==
%% <ul>
%%   <li>`where' - List of conditions (required, unless an id scan is used)</li>
%%   <li>`select' - Fields to return (optional, defaults to full doc)</li>
%%   <li>`order_by' - Field or variable to sort by (optional)</li>
%%   <li>`limit' - Maximum results (optional)</li>
%%   <li>`offset' - Skip first N results (optional)</li>
%%   <li>`include_docs' - Include full documents (optional, default true)</li>
%%   <li>`flat' - When true (with `include_docs'), return flat documents
%%       `Doc#{&lt;&lt;"id"&gt;&gt;}' instead of `#{&lt;&lt;"id"&gt;&gt;, &lt;&lt;"doc"&gt;&gt;}' wrappers
%%       (optional, default false)</li>
%% </ul>
%%
%% == Id scans (primary key) ==
%% Standalone scans over the document id, ordered, O(matches), without a
%% `where' clause (the id is not in the path index):
%% <ul>
%%   <li>`id_prefix' - binary; all docs whose id starts with the prefix</li>
%%   <li>`id_range' - `{Start, End}'; docs with `Start =&lt; id &lt; End'
%%       (half-open). `Start'/`End' may be `undefined' for an open bound</li>
%% </ul>
%% Hierarchical/scannable keys should be modelled in the id (e.g.
%% `&lt;&lt;"user:123"&gt;&gt;'); other fields use `where'.
%%
%% == Result shape ==
%% With `include_docs => true' (the default), each result is a wrapper
%% `#{&lt;&lt;"id"&gt;&gt; => Id, &lt;&lt;"doc"&gt;&gt; => Doc}' (use `flat => true' for the flat
%% document; flat docs carry `&lt;&lt;"id"&gt;&gt;' but not `&lt;&lt;"_rev"&gt;&gt;' - use
%% {@link get_doc/2} if the rev is needed). With `include_docs => false'
%% each result is `#{&lt;&lt;"id"&gt;&gt; => Id}'.
%%
%% == Conditions ==
%% <ul>
%%   <li>`{path, Path, Value}' - Equality match on path</li>
%%   <li>`{compare, Path, Op, Value}' - Comparison (Op: '&gt;', '&lt;', '&gt;=', '=&lt;', '=/=')</li>
%%   <li>`{'and', [Clauses]}' - All conditions must match</li>
%%   <li>`{'or', [Clauses]}' - Any condition must match</li>
%%   <li>`{'not', Clause}' - Negation</li>
%%   <li>`{in, Path, Values}' - Value in list</li>
%%   <li>`{contains, Path, Value}' - Array contains value</li>
%%   <li>`{exists, Path}' - Path exists</li>
%%   <li>`{missing, Path}' - Path does not exist</li>
%%   <li>`{regex, Path, Pattern}' - Regex match</li>
%%   <li>`{prefix, Path, Prefix}' - String prefix match</li>
%% </ul>
%%
%% == Example ==
%% ```
%% %% Find all active users in org1
%% {ok, Results} = barrel_docdb:find(<<"mydb">>, #{
%%     where => [
%%         {path, [<<"type">>], <<"user">>},
%%         {path, [<<"org_id">>], <<"org1">>},
%%         {path, [<<"status">>], <<"active">>}
%%     ],
%%     limit => 100
%% }).
%% '''
%%
%% @param Db Database name or pid
%% @param QuerySpec Query specification map
%% @returns `{ok, [Document], Meta}' or `{error, Reason}'
%%          where Meta = #{has_more => boolean(), continuation => binary(), last_seq => seq()}
%% @see find/3
%% @see explain/2
-spec find(binary() | pid(), map()) -> {ok, [map()], map()} | {error, term()}.
find(Db, QuerySpec) ->
    find(Db, QuerySpec, #{}).

%% @doc Find documents with additional options.
%%
%% Same as `find/2' but allows merging additional options into the query.
%% Supports chunked execution with continuation tokens for large result sets.
%%
%% == Example ==
%% ```
%% %% Basic query
%% {ok, Results, Meta} = barrel_docdb:find(<<"mydb">>,
%%     #{where => [{path, [<<"type">>], <<"user">>}]},
%%     #{limit => 10, include_docs => false}
%% ).
%%
%% %% Chunked iteration
%% {ok, R1, #{has_more := true, continuation := Token}} =
%%     barrel_docdb:find(Db, Query, #{chunk_size => 100}),
%% {ok, R2, #{has_more := false}} =
%%     barrel_docdb:find(Db, Query, #{continuation => Token}).
%% '''
%%
%% @param Db Database name or pid
%% @param QuerySpec Query specification map
%% @param Opts Additional options: chunk_size, continuation, include_docs, limit, etc.
%% @returns `{ok, [Document], Meta}' or `{error, Reason}'
%%          where Meta = #{has_more => boolean(), continuation => binary(), last_seq => seq()}
-spec find(binary() | pid(), map(), map()) -> {ok, [map()], map()} | {error, term()}.
find(Db, QuerySpec, Opts) ->
    MetricsDbName = db_name(Db),
    Start = erlang:monotonic_time(millisecond),
    %% Queries already execute in the caller; resolve the store ref from
    %% persistent_term when given a name so we skip two writer round-trips
    %% (get_store_ref + info).
    Result = case reader_store(Db) of
        {ok, FastStoreRef} ->
            do_find(FastStoreRef, Db, QuerySpec, Opts);
        undefined ->
            with_db(Db, fun(Pid) ->
                {ok, StoreRef} = barrel_db_server:get_store_ref(Pid),
                {ok, Info} = barrel_db_server:info(Pid),
                DbName = maps:get(name, Info),
                do_find(StoreRef, DbName, QuerySpec, Opts)
            end)
    end,
    %% Record query metrics
    Duration = erlang:monotonic_time(millisecond) - Start,
    barrel_metrics:inc_query_ops(MetricsDbName),
    barrel_metrics:observe_query_latency(MetricsDbName, Duration),
    case Result of
        {ok, Results, _Meta} ->
            barrel_metrics:observe_query_results(MetricsDbName, length(Results));
        _ ->
            ok
    end,
    Result.

%% @private Compile and execute a query against a resolved store ref.
-spec do_find(barrel_store_rocksdb:db_ref(), binary(), map(), map()) ->
    {ok, [map()], map()} | {error, term()}.
do_find(StoreRef, DbName, QuerySpec, Opts) ->
    %% Default include_docs to true for find API
    DefaultOpts = #{include_docs => true},
    MergedSpec = maps:merge(maps:merge(DefaultOpts, QuerySpec), Opts),
    case barrel_query:compile(MergedSpec) of
        {ok, Plan} ->
            %% Use chunked execution with configurable chunk_size
            %% If query has a limit, use min(limit, chunk_size) to respect it
            DefaultChunkSize = maps:get(chunk_size, Opts, 1000),
            EffectiveChunkSize = case maps:get(limit, MergedSpec, undefined) of
                undefined -> DefaultChunkSize;
                Limit when Limit < DefaultChunkSize -> Limit;
                _ -> DefaultChunkSize
            end,
            ChunkOpts = case maps:get(continuation, Opts, undefined) of
                undefined -> #{chunk_size => EffectiveChunkSize};
                Token -> #{chunk_size => EffectiveChunkSize, continuation => Token}
            end,
            barrel_query:execute(StoreRef, DbName, Plan, ChunkOpts);
        {error, _} = Error ->
            Error
    end.

%% @doc Explain a query execution plan.
%%
%% Returns information about how a query would be executed without
%% actually running it. Useful for understanding query performance
%% and optimization.
%%
%% == Example ==
%% ```
%% {ok, Explanation} = barrel_docdb:explain(<<"mydb">>, #{
%%     where => [{path, [<<"type">>], <<"user">>}]
%% }),
%% Strategy = maps:get(strategy, Explanation).
%% %% Returns: index_seek | index_scan | multi_index | full_scan
%% '''
%%
%% @param Db Database name or pid (unused, for API consistency)
%% @param QuerySpec Query specification map
%% @returns `{ok, ExplanationMap}' or `{error, Reason}'
-spec explain(binary() | pid(), map()) -> {ok, map()} | {error, term()}.
explain(Db, QuerySpec) ->
    DbName = db_name(Db),
    barrel_trace:with_db_span(explain, DbName, fun() ->
        case barrel_query:compile(QuerySpec) of
            {ok, Plan} ->
                {ok, barrel_query:explain(Plan)};
            {error, _} = Error ->
                barrel_trace:record_error(Error),
                Error
        end
    end).

%% @doc Run a BQL query (see barrel_bql) against document indexes.
%%
%% Table-function sources and SUBSCRIBE need the barrel module: this
%% entry point is documents only.
%%
%% == Example ==
%% ```
%% {ok, Rows, Meta} = barrel_docdb:query(<<"mydb">>,
%%     <<"SELECT title FROM db WHERE type = 'post' LIMIT 10">>),
%% {ok, Rows2, _} = barrel_docdb:query(<<"mydb">>,
%%     <<"SELECT * FROM db WHERE org = $org">>,
%%     #{params => #{<<"org">> => <<"acme">>}}).
%% '''
%%
%% Streamable queries (no ORDER BY, no UNNEST) keep find/3's chunk
%% semantics: Meta carries has_more and a continuation to pass back in
%% Opts. ORDER BY and UNNEST materialize the full result.
%%
%% @param Db Database name or pid
%% @param Bql BQL source text
%% @param Opts params, chunk_size, continuation
-spec 'query'(binary() | pid(), binary() | string()) ->
    {ok, [map()], map()} | {error, term()}.
'query'(Db, Bql) ->
    'query'(Db, Bql, #{}).

-spec 'query'(binary() | pid(), binary() | string(), map()) ->
    {ok, [map()], map()} | {error, term()}.
'query'(Db, Bql, Opts) ->
    Params = maps:get(params, Opts, #{}),
    case barrel_bql:compile(Bql, #{params => Params}) of
        {ok, #{source := {table_fn, Fn, _}}} ->
            {error, {table_fn_requires_barrel, Fn}};
        {ok, #{subscribe := true}} ->
            {error, {unsupported, subscribe}};
        {ok, Plan} ->
            barrel_bql_exec:run(Db, Plan, maps:remove(params, Opts));
        {error, _} = Error ->
            Error
    end.

%%====================================================================
%% Changes
%%====================================================================

%% @doc Get changes since an HLC timestamp.
%%
%% Returns all document changes since the given HLC timestamp. Use `first'
%% to get all changes from the beginning.
%%
%% == Example ==
%% ```
%% %% Get all changes
%% {ok, Changes, LastHlc} = barrel_docdb:get_changes(<<"mydb">>, first),
%%
%% %% Get incremental changes
%% {ok, NewChanges, NewHlc} = barrel_docdb:get_changes(<<"mydb">>, LastHlc).
%% '''
%%
%% @param Db Database name or pid
%% @param Since HLC timestamp or `first'
%% @returns `{ok, [Change], LastHlc}' where each change has id, hlc, rev, changes
%% @see get_changes/3
-spec get_changes(binary() | pid(), barrel_hlc:timestamp() | first) ->
    {ok, [map()], barrel_hlc:timestamp()}.
get_changes(Db, Since) ->
    get_changes(Db, Since, #{}).

%% @doc Get changes with options.
%%
%% == Options ==
%% <ul>
%%   <li>`limit' - Maximum number of changes to return</li>
%%   <li>`include_docs' - Include full documents in results</li>
%%   <li>`descending' - Reverse order</li>
%%   <li>`doc_ids' - Filter to specific document IDs</li>
%%   <li>`paths' - MQTT-style path patterns (uses the path index)</li>
%%   <li>`query' - Query spec filter over document bodies</li>
%%   <li>`channel' - A configured channel: one bounded scan of the
%%       write-time channel feed (not combinable with paths/doc_ids;
%%       `include_leaves' surfaces departure rows tagged `left')</li>
%% </ul>
%%
%% @param Db Database name or pid
%% @param Since HLC timestamp or `first'
%% @param Opts Query options
%% @returns `{ok, [Change], LastHlc}'
-spec get_changes(binary() | pid(), barrel_hlc:timestamp() | first, map()) ->
    {ok, [map()], barrel_hlc:timestamp()} | {error, term()}.
get_changes(Db, Since, Opts) ->
    DbName = db_name(Db),
    barrel_trace:with_db_span(changes, DbName, fun() ->
        case reader_store(Db) of
            {ok, StoreRef} ->
                barrel_changes:get_changes(StoreRef, Db, Since, Opts);
            undefined ->
                with_db(Db, fun(Pid) ->
                    {ok, StoreRef} = barrel_db_server:get_store_ref(Pid),
                    {ok, Info} = barrel_db_server:info(Pid),
                    DbNameInner = maps:get(name, Info),
                    barrel_changes:get_changes(StoreRef, DbNameInner, Since, Opts)
                end)
        end
    end).

%% @doc Read one page of the changes feed for an index that follows it.
%%
%% The page and its watermark come from one storage snapshot, and each
%% change carries the body stored with its feed row, so a document
%% rewritten during the read can never pair one version's sequence with
%% another version's body. `Since' is `first' or a sequence returned
%% earlier (12-byte encoded HLC, exclusive). When fewer than `limit'
%% rows remain, `Next' equals the watermark: every write up to it has
%% been read, including rows a later write or a purge removed.
%%
%% Each change is `#{id, seq, rev, num_conflicts}' plus `deleted => true'
%% for a tombstone, or `doc' (with `id') and, for a document with a TTL,
%% `expires_at' in milliseconds. Options: `limit' (default 100, at most
%% 10000).
-spec read_feed(binary() | pid(), first | binary(), map()) ->
    {ok, [map()], Next :: binary(),
     #{instance_id := binary(), last_seq := binary()}} | {error, term()}.
read_feed(Db, Since, Opts) when Since =:= first; is_binary(Since), byte_size(Since) =:= 12 ->
    case maps:get(limit, Opts, 100) of
        Limit when is_integer(Limit), Limit >= 1, Limit =< 10000 ->
            case resolve_db_name(Db) of
                {ok, DbName} -> read_feed_open(DbName, Since, Limit);
                {error, _} = Err -> Err
            end;
        Limit ->
            {error, {invalid_limit, Limit}}
    end;
read_feed(_Db, Since, _Opts) ->
    {error, {invalid_since, Since}}.

read_feed_open(DbName, Since, Limit) ->
    case db_instance_id(DbName) of
        {ok, InstanceId} ->
            Read = fun(StoreRef) ->
                case barrel_changes:read_feed(StoreRef, DbName, Since, Limit) of
                    {ok, Changes, Next, Watermark} ->
                        {ok, Changes, Next,
                         #{instance_id => InstanceId, last_seq => Watermark}};
                    {error, _} = Err ->
                        Err
                end
            end,
            case reader_store(DbName) of
                {ok, StoreRef} -> Read(StoreRef);
                undefined ->
                    with_db(DbName, fun(Pid) ->
                        {ok, StoreRef} = barrel_db_server:get_store_ref(Pid),
                        Read(StoreRef)
                    end)
            end;
        {error, _} = Err ->
            Err
    end.

%% @doc Subscribe to a changes stream.
%%
%% Returns a stream pid that can be used to iterate over changes
%% as they occur.
%%
%% == Example ==
%% ```
%% {ok, Stream} = barrel_docdb:subscribe_changes(<<"mydb">>, first),
%% %% Use barrel_changes_stream:next/1 to get changes
%% '''
%%
%% @param Db Database name or pid
%% @param Since Starting HLC timestamp
%% @returns `{ok, StreamPid}'
%% @see subscribe_changes/3
-spec subscribe_changes(binary() | pid(), barrel_hlc:timestamp() | first) ->
    {ok, pid()} | {error, term()}.
subscribe_changes(Db, Since) ->
    subscribe_changes(Db, Since, #{}).

%% @doc Subscribe to a changes stream with options.
%%
%% @param Db Database name or pid
%% @param Since Starting HLC timestamp
%% @param Opts Stream options
%% @returns `{ok, StreamPid}'
-spec subscribe_changes(binary() | pid(), barrel_hlc:timestamp() | first, map()) ->
    {ok, pid()} | {error, term()}.
subscribe_changes(Db, Since, Opts) ->
    case reader_store(Db) of
        {ok, StoreRef} ->
            %% the stream ends when the database process does
            with_db(Db, fun(Pid) ->
                barrel_changes_stream:start_link(
                  StoreRef, Db, Opts#{since => Since, db => Pid})
            end);
        undefined ->
            with_db(Db, fun(Pid) ->
                {ok, StoreRef} = barrel_db_server:get_store_ref(Pid),
                {ok, Info} = barrel_db_server:info(Pid),
                DbName = maps:get(name, Info),
                StreamOpts = Opts#{since => Since, db => Pid},
                barrel_changes_stream:start_link(StoreRef, DbName, StreamOpts)
            end)
    end.

%%====================================================================
%% Tagged Outbox
%%====================================================================

%% @doc Fold over pending outbox entries for a tag, in HLC order.
%%
%% Entries are written atomically with the document batch when a write
%% carries the `outbox => [Tag]' option (see {@link put_doc/3}). The fold
%% runs in the caller's process against the store; the database must be
%% addressed by name and open. `Fun(Entry, Acc)' receives
%% `#{hlc, id, rev, deleted}' and returns `{ok, Acc}' or `{stop, Acc}'.
%%
%% @see outbox_ack/3
-spec outbox_fold(binary(), binary(), fun((barrel_outbox:entry(), term()) ->
    {ok, term()} | {stop, term()}), term()) -> term() | {error, term()}.
outbox_fold(Db, Tag, Fun, Acc) ->
    outbox_fold(Db, Tag, Fun, Acc, #{}).

%% @doc Fold over pending outbox entries with options (`limit').
-spec outbox_fold(binary(), binary(), fun((barrel_outbox:entry(), term()) ->
    {ok, term()} | {stop, term()}), term(), map()) -> term() | {error, term()}.
outbox_fold(Db, Tag, Fun, Acc, Opts) ->
    case reader_store(Db) of
        {ok, StoreRef} ->
            barrel_outbox:fold(StoreRef, Db, Tag, Fun, Acc, Opts);
        undefined ->
            {error, not_found}
    end.

%% @doc Acknowledge processed outbox entries by their exact HLC keys.
%%
%% Ack-by-exact-key is race-free: if a document was rewritten while its
%% entry was being processed, the new entry lives at a different HLC key
%% and re-drives the consumer; deleting the processed key never loses
%% work.
-spec outbox_ack(binary() | pid(), binary(), [barrel_hlc:timestamp()]) ->
    ok | {error, term()}.
outbox_ack(Db, Tag, Hlcs) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:outbox_ack(Pid, Tag, Hlcs)
    end).

%% @doc Store a computed embedding as a document's embedding column.
%%
%% Embeddings are derived data kept outside the body: this never bumps
%% the revision or emits a change. CAS on `ExpectedRev': a conflict
%% means a newer write exists. Read back with the `include_embedding'
%% option of {@link get_doc/3}.
-spec set_doc_embedding(binary() | pid(), binary(), binary(), [number()]) ->
    ok | {error, conflict | not_found | term()}.
set_doc_embedding(Db, DocId, ExpectedRev, Vector) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:set_doc_embedding(Pid, DocId, ExpectedRev, Vector)
    end).

%%====================================================================
%% Replication Primitives
%%====================================================================

%% @doc A document's full replication state: `#{id, state, digest,
%% bodies, vectors}', where `state' is barrel_live:encode_state/1, `bodies'
%% maps each live version's token to its body and `vectors' the winner's
%% token to its client-supplied vector, when it has one.
-spec get_doc_state(binary() | pid(), binary()) ->
    {ok, map()} | {error, term()}.
get_doc_state(Db, DocId) ->
    with_db(Db, fun(Pid) -> barrel_db_server:get_doc_state(Pid, DocId) end).

%% @doc Deleted documents kept as stubs, and the bytes they hold (their
%% state and change row): `#{stubs, bytes}'. Scans the change feed in
%% the caller; the `barrel_db_stubs_*' gauges are refreshed the same way
%% after each retention sweep.
-spec stub_stats(binary() | pid()) -> {ok, #{stubs := non_neg_integer(),
                                             bytes := non_neg_integer()}}
                                      | {error, term()}.
stub_stats(Db) ->
    case resolve_db_name(Db) of
        {ok, Name} ->
            case persistent_term:get({barrel_store, Name}, undefined) of
                undefined -> {error, not_found};
                StoreRef ->
                    {N, B} = barrel_db_server:stub_census(StoreRef, Name),
                    {ok, #{stubs => N, bytes => B}}
            end;
        {error, _} = Err ->
            Err
    end.

%% @doc Merge a peer's full document state into this database. Nothing
%% is written when the merged state equals the current one.
-spec put_doc_state(binary() | pid(), binary(), binary(),
                    #{binary() => map()}) ->
    {ok | unchanged, binary(), binary()} | {error, term()}.
put_doc_state(Db, DocId, StateBin, Bodies) ->
    put_doc_state(Db, DocId, StateBin, Bodies, #{}).

%% @doc put_doc_state/4 with the client vectors of the peer's versions
%% (`vectors' in get_doc_state/2), by version token. The target stores
%% the vector of its winner as the client's.
-spec put_doc_state(binary() | pid(), binary(), binary(),
                    #{binary() => map()}, #{binary() => [number()]}) ->
    {ok | unchanged, binary(), binary()} | {error, term()}.
put_doc_state(Db, DocId, StateBin, Bodies, Vectors) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:put_doc_state(Pid, DocId, StateBin, Bodies, Vectors)
    end).

%% @doc Repair stored bodies from a healthy copy: `Bodies' maps version
%% tokens to their bodies (as get_doc_state/2 returns them). Each live,
%% non-deleted version stored with a different body gets the given one;
%% the state does not change, an empty body is never written. Returns
%% the tokens rewritten. Used by barrel_rep:reconcile/3.
-spec repair_doc_bodies(binary() | pid(), binary(), #{binary() => map()}) ->
    {ok, binary(), [binary()]} | {error, term()}.
repair_doc_bodies(Db, DocId, Bodies) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:repair_doc_bodies(Pid, DocId, Bodies)
    end).

%% @doc Which offered document states differ from this database's:
%% `#{DocId => Digest}' in, `#{DocId => missing | have}' out.
-spec diff_states(binary() | pid(), #{binary() => binary()}) ->
    {ok, #{binary() => missing | have}} | {error, term()}.
diff_states(Db, DigestMap) ->
    with_db(Db, fun(Pid) -> barrel_db_server:diff_states(Pid, DigestMap) end).

%% @doc Apply one version from a peer that replicates a version at a
%% time (an older server or client). It is ignored when this document
%% has seen that exact version, else kept as a conflict; it never
%% removes anything. Current peers replicate full states
%% (put_doc_state/4).
%%
%% @param Db Database name or pid
%% @param Doc Document map (must include `<<"id">>')
%% @param VersionToken The source's version token for this write
%% @param VVBin The source doc's encoded version vector
%% @param Deleted Whether this version is a tombstone
%% @returns `{ok, DocId, WinnerToken}'
-spec put_version(binary() | pid(), map(), binary(), binary(), boolean()) ->
    {ok, binary(), binary()} | {error, term()}.
put_version(Db, Doc, VersionToken, VVBin, Deleted) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:put_version(Pid, Doc, VersionToken, VVBin, Deleted)
    end).

%% @doc The replication diff: which offered versions does this database
%% not cover? Takes `#{DocId => VersionToken}', answers
%% `#{DocId => missing | have}' (`have' = the doc's version vector
%% contains the offered version).
-spec diff_versions(binary() | pid(), #{binary() => binary()}) ->
    {ok, #{binary() => missing | have}} | {error, term()}.
diff_versions(Db, TokenMap) ->
    with_db(Db, fun(Pid) ->
        barrel_db_server:diff_versions(Pid, TokenMap)
    end).

%% @doc Read a document for replication: current body (tombstones
%% included) plus its version token, encoded version vector, and deleted
%% flag. Caller-side read; the database must be addressed by name.
-spec get_doc_for_replication(binary(), binary()) ->
    {ok, #{doc := map(), version := binary(), vv := binary(),
           deleted := boolean()}} | {error, term()}.
get_doc_for_replication(Db, DocId) ->
    case reader_store(Db) of
        {ok, StoreRef} ->
            barrel_docdb_reader:get_replication_doc(StoreRef, Db, DocId);
        undefined ->
            {error, not_found}
    end.

%%====================================================================
%% Retained History
%%====================================================================

%% @doc Fold over the retained history log in HLC order. Runs in the
%% caller's process. See barrel_history for the entry shape.
-spec fold_history(binary(), fun((barrel_history:entry(), term()) ->
                                 {ok, term()} | {stop, term()}), term()) ->
    {ok, term()} | {error, term()}.
fold_history(Db, Fun, Acc) ->
    fold_history(Db, Fun, Acc, #{}).

%% @doc Fold over the retained history log with options
%% (`from', `to', `limit').
-spec fold_history(binary(), fun((barrel_history:entry(), term()) ->
                                 {ok, term()} | {stop, term()}), term(),
                   map()) -> {ok, term()} | {error, term()}.
fold_history(Db, Fun, Acc, Opts) ->
    case reader_store(Db) of
        {ok, StoreRef} ->
            {ok, barrel_history:fold(StoreRef, Db, Fun, Acc, Opts)};
        undefined ->
            {error, not_found}
    end.

%% @doc Every version of a document still resolvable: the current
%% winner plus conflict and superseded siblings.
-spec get_doc_versions(binary(), binary()) ->
    {ok, [map()]} | {error, term()}.
get_doc_versions(Db, DocId) ->
    case reader_store(Db) of
        {ok, StoreRef} ->
            barrel_history:get_doc_versions(StoreRef, Db, DocId);
        undefined ->
            {error, not_found}
    end.

%% @doc The body of one version of a document (current or archived).
-spec get_version_body(binary(), binary(), binary()) ->
    {ok, map()} | {error, term()}.
get_version_body(Db, DocId, VersionToken) ->
    get_version_body(Db, DocId, VersionToken, #{}).

%% @doc get_version_body/3 with options: `include_embedding => true'
%% adds the version's vector as `_embedding', as get_doc/3 does for the
%% current version. A past version keeps the vector its writer supplied
%% until retention removes the version.
-spec get_version_body(binary(), binary(), binary(), map()) ->
    {ok, map()} | {error, term()}.
get_version_body(Db, DocId, VersionToken, Opts) ->
    case reader_store(Db) of
        {ok, StoreRef} ->
            barrel_history:get_version_body(StoreRef, Db, DocId, VersionToken,
                                            Opts);
        undefined ->
            {error, not_found}
    end.

%% @doc The oldest HLC the history is complete from (`undefined' means
%% complete since database creation).
-spec history_floor(binary()) ->
    barrel_hlc:timestamp() | undefined | {error, term()}.
history_floor(Db) ->
    case reader_store(Db) of
        {ok, StoreRef} ->
            barrel_history:history_floor(StoreRef, Db);
        undefined ->
            {error, not_found}
    end.

%% @doc Run a retention sweep now (the database also sweeps on a
%% timer). Returns sweep statistics and the new floor.
-spec sweep_retention(binary() | pid()) -> {ok, map()} | {error, term()}.
sweep_retention(Db) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:sweep_retention(Pid)
    end).

%% @doc Run one doc TTL sweep pass now (see the ttl_sweep_interval
%% database option). Returns the number of docs tombstoned.
-spec sweep_ttl(binary() | pid()) -> {ok, non_neg_integer()} | {error, term()}.
sweep_ttl(Db) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:sweep_ttl(Pid)
    end).

%%====================================================================
%% Local Documents
%%====================================================================

%% @doc Store a local document.
%%
%% Local documents are stored in the database but are NOT replicated.
%% They are typically used for storing replication checkpoints and
%% other metadata.
%%
%% == Example ==
%% ```
%% ok = barrel_docdb:put_local_doc(<<"mydb">>, <<"_local/checkpoint">>, #{
%%     <<"last_seq">> => <<"100">>
%% }).
%% '''
%%
%% @param Db Database name or pid
%% @param DocId Local document ID
%% @param Doc Document content
%% @returns `ok'
-spec put_local_doc(binary() | pid(), binary(), map()) -> ok | {error, term()}.
put_local_doc(Db, DocId, Doc) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:put_local_doc(Pid, DocId, Doc)
    end).

%% @doc put_local_doc/3 with options. `sync => true' returns once the
%% document is on disk, so it survives a power cut.
-spec put_local_doc(binary() | pid(), binary(), map(), map()) ->
    ok | {error, term()}.
put_local_doc(Db, DocId, Doc, Opts) when is_map(Opts) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:put_local_doc(Pid, DocId, Doc, Opts)
    end).

%% @doc Get a local document.
%%
%% @param Db Database name or pid
%% @param DocId Local document ID
%% @returns `{ok, Document}' or `{error, not_found}'
-spec get_local_doc(binary() | pid(), binary()) -> {ok, map()} | {error, not_found}.
get_local_doc(Db, DocId) ->
    with_db(Db, fun(Pid) ->
        barrel_db_server:get_local_doc(Pid, DocId)
    end).

%% @doc Delete a local document.
%%
%% @param Db Database name or pid
%% @param DocId Local document ID
%% @returns `ok' or `{error, not_found}'
-spec delete_local_doc(binary() | pid(), binary()) -> ok | {error, not_found}.
delete_local_doc(Db, DocId) ->
    with_writer(Db, fun(Pid) ->
        barrel_db_server:delete_local_doc(Pid, DocId)
    end).

%% @doc Fold local documents whose id starts with a prefix. Local
%% docs bypass the path index, so this is the only way to enumerate
%% them (find/2 cannot see them).
%%
%% @param Db Database name or pid
%% @param Prefix Document ID prefix to filter by
%% @param Fun Callback function(DocId, Doc, Acc) -> NewAcc
%% @param Acc0 Initial accumulator
%% @returns `{ok, FinalAcc}'
-spec fold_local_docs(binary() | pid(), binary(),
                      fun((binary(), map(), term()) -> term()), term()) ->
    {ok, term()} | {error, term()}.
fold_local_docs(Db, Prefix, Fun, Acc0) ->
    with_db(Db, fun(Pid) ->
        barrel_db_server:fold_local_docs(Pid, Prefix, Fun, Acc0)
    end).

%%====================================================================
%% System Documents (Global)
%%====================================================================
%% System documents are global (not per-database) and stored in a
%% special _barrel_system database. They're used for global configuration
%% like replication tasks, node settings, etc.

%% @doc Ensure the system database exists.
%% Called automatically by system_doc operations.
-spec ensure_system_db() -> ok.
ensure_system_db() ->
    case db_info(?SYSTEM_DB) of
        {ok, _} ->
            ok;
        {error, not_found} ->
            {ok, _} = create_db(?SYSTEM_DB, ?SYSTEM_DB_OPTS),
            ok
    end.

%% @doc Store a global system document.
%%
%% System documents are stored in the `_barrel_system' database and are
%% NOT replicated. They are used for global configuration and state.
%%
%% == Example ==
%% ```
%% ok = barrel_docdb:put_system_doc(<<"global_config">>, #{
%%     <<"max_dbs">> => 100
%% }).
%% '''
%%
%% @param DocId System document ID
%% @param Doc Document content
%% @returns `ok'
-spec put_system_doc(binary(), map()) -> ok | {error, term()}.
put_system_doc(DocId, Doc) ->
    ensure_system_db(),
    put_local_doc(?SYSTEM_DB, DocId, Doc).

%% @doc Get a global system document.
%%
%% @param DocId System document ID
%% @returns `{ok, Document}' or `{error, not_found}'
-spec get_system_doc(binary()) -> {ok, map()} | {error, not_found}.
get_system_doc(DocId) ->
    ensure_system_db(),
    get_local_doc(?SYSTEM_DB, DocId).

%% @doc Return this node's stable identity.
%%
%% The id is generated once (hostname plus a random suffix) and persisted in
%% the `_node_id' system document. It has no dependency on discovery or
%% federation; it is a building block an external cluster or discovery layer
%% can use to identify this node.
%%
%% @returns the node id binary
-spec node_id() -> binary().
node_id() ->
    case get_system_doc(<<"_node_id">>) of
        {ok, #{<<"node_id">> := NodeId}} ->
            NodeId;
        {error, not_found} ->
            {ok, Hostname} = inet:gethostname(),
            Random = base64:encode(crypto:strong_rand_bytes(8)),
            NodeId = <<(list_to_binary(Hostname))/binary, "-", Random/binary>>,
            ok = put_system_doc(<<"_node_id">>, #{<<"node_id">> => NodeId}),
            NodeId
    end.

%% @doc Delete a global system document.
%%
%% @param DocId System document ID
%% @returns `ok' or `{error, not_found}'
-spec delete_system_doc(binary()) -> ok | {error, not_found}.
delete_system_doc(DocId) ->
    ensure_system_db(),
    delete_local_doc(?SYSTEM_DB, DocId).

%% @doc Fold over system documents with a given prefix.
%%
%% == Example ==
%% ```
%% {ok, Federations} = barrel_docdb:fold_system_docs(
%%     <<"federation:">>,
%%     fun(_DocId, Doc, Acc) -> [Doc | Acc] end,
%%     []
%% ).
%% '''
%%
%% @param Prefix Document ID prefix to filter by
%% @param Fun Callback function(DocId, Doc, Acc) -> NewAcc
%% @param Acc0 Initial accumulator
%% @returns `{ok, FinalAcc}'
-spec fold_system_docs(binary(), fun((binary(), map(), term()) -> term()), term()) ->
    {ok, term()}.
fold_system_docs(Prefix, Fun, Acc0) ->
    ensure_system_db(),
    case db_pid(?SYSTEM_DB) of
        {ok, Pid} ->
            barrel_db_server:fold_local_docs(Pid, Prefix, Fun, Acc0);
        {error, _} ->
            {ok, Acc0}
    end.

%%====================================================================
%% HLC (Hybrid Logical Clock)
%%====================================================================

%% @doc Get the current global HLC timestamp.
%%
%% Returns the current Hybrid Logical Clock timestamp without advancing
%% the clock. The HLC is node-global and used for ordering events across
%% distributed machines.
%%
%% == Example ==
%% ```
%% TS = barrel_docdb:get_hlc().
%% %% TS is a #timestamp{wall_time, logical} record
%% '''
%%
%% @returns The current HLC timestamp
-spec get_hlc() -> barrel_hlc:timestamp().
get_hlc() ->
    barrel_hlc:get_hlc().

%% @doc This database's stable per-instance source id (the version
%% author). Per database INSTANCE, not per name: deleting a database and
%% recreating one under the same name mints a fresh id, since the
%% underlying `ensure_source_id/2' keys off what is actually persisted,
%% not the name alone. Callers that need to detect "this is still the
%% same database I originally bound to, not a same-named replacement"
%% (see barrel_ngram's corpus lifecycle) compare this value, not the
%% name.
%%
%% `{error, not_found}' if `Db' does not resolve to a currently-open
%% database (an invalid ref, or one that was never opened in this VM).
-spec db_instance_id(binary() | pid()) -> {ok, binary()} | {error, term()}.
db_instance_id(Db) ->
    case resolve_db_name(Db) of
        {ok, DbName} ->
            try
                {ok, barrel_db_server:source_id(DbName)}
            catch
                error:badarg -> {error, not_found}
            end;
        {error, _} = Err ->
            Err
    end.

%% @doc The storage environment of an open database: `default' for a
%% plaintext store, or the encrypted environment handle. A store derived
%% from the database (an index over its documents) opens with the same
%% handle so it is encrypted with the database key.
-spec store_env(binary() | pid()) ->
    {ok, default | rocksdb:env_handle()} | {error, term()}.
store_env(Db) ->
    case resolve_db_name(Db) of
        {ok, DbName} ->
            Env = fun(#{env := Handle}) -> {ok, Handle};
                     (_) -> {ok, default}
                  end,
            case reader_store(DbName) of
                {ok, StoreRef} -> Env(StoreRef);
                undefined ->
                    with_db(DbName, fun(Pid) ->
                        {ok, StoreRef} = barrel_db_server:get_store_ref(Pid),
                        Env(StoreRef)
                    end)
            end;
        {error, _} = Err ->
            Err
    end.

%% @doc Observed version of an open database: its instance id and the
%% encoded HLC of its last write, read now (a freshness hint, not a snapshot).
-spec db_observed_version(binary() | pid()) ->
    {ok, #{instance_id := binary(), last_seq := binary()}} | {error, term()}.
db_observed_version(Db) ->
    case resolve_db_name(Db) of
        {ok, DbName} ->
            case db_instance_id(DbName) of
                {ok, InstanceId} ->
                    case db_last_seq(DbName) of
                        {ok, LastSeq} ->
                            {ok, #{instance_id => InstanceId,
                                   last_seq => LastSeq}};
                        {error, _} = Err ->
                            Err
                    end;
                {error, _} = Err ->
                    Err
            end;
        {error, _} = Err ->
            Err
    end.

db_last_seq(DbName) ->
    case reader_store(DbName) of
        {ok, StoreRef} ->
            {ok, barrel_changes:get_last_seq(StoreRef, DbName)};
        undefined ->
            with_db(DbName, fun(Pid) ->
                {ok, StoreRef} = barrel_db_server:get_store_ref(Pid),
                {ok, barrel_changes:get_last_seq(StoreRef, DbName)}
            end)
    end.

%% @doc Synchronize with a remote HLC timestamp.
%%
%% Call this when receiving data from another node to maintain causality.
%% The local clock is updated to reflect the remote timestamp, ensuring
%% that subsequent events are ordered after the received data.
%%
%% == Example ==
%% ```
%% %% When receiving data from another node:
%% RemoteHlc = ... %% HLC from remote node
%% {ok, NewHlc} = barrel_docdb:sync_hlc(RemoteHlc).
%% '''
%%
%% @param RemoteHlc The HLC timestamp from the remote node
%% @returns `{ok, UpdatedHlc}' or `{error, clock_skew}'
-spec sync_hlc(barrel_hlc:timestamp()) -> {ok, barrel_hlc:timestamp()} | {error, clock_skew}.
sync_hlc(RemoteHlc) ->
    barrel_hlc:sync_hlc(RemoteHlc).

%% @doc Generate a new HLC timestamp.
%%
%% Creates a new timestamp and advances the clock. Use this when creating
%% events that will be sent to other nodes or need to be ordered.
%%
%% == Example ==
%% ```
%% TS = barrel_docdb:new_hlc().
%% %% Use TS for ordering the event
%% '''
%%
%% @returns A new HLC timestamp
-spec new_hlc() -> barrel_hlc:timestamp().
new_hlc() ->
    barrel_hlc:new_hlc().

%%====================================================================
%% Path Subscriptions
%%====================================================================

%% @doc Subscribe to document changes matching a path pattern.
%%
%% Subscribes the calling process to receive notifications for document
%% changes that match the given MQTT-style path pattern. Notifications
%% are sent as messages of the form:
%%
%% `{barrel_change, DbName, #{id => DocId, rev => Rev, hlc => Hlc,
%%                            deleted => boolean(), paths => [binary()]}}'
%%
%% == Pattern Syntax ==
%%
%% Patterns use MQTT-style wildcards:
%% <ul>
%%   <li>`+' matches exactly one path level (e.g., `<<"users/+/profile">>')</li>
%%   <li>`#' matches zero or more levels (e.g., `<<"orders/#">>')</li>
%% </ul>
%%
%% Paths are derived from document field structure:
%% `#{<<"users">> => #{<<"123">> => #{<<"name">> => <<"Alice">>}}}'
%% produces paths like `<<"users/123/name/Alice">>'.
%%
%% == Example ==
%% ```
%% %% Subscribe to all user profile changes
%% {ok, SubRef} = barrel_docdb:subscribe(<<"mydb">>, <<"users/+/profile/#">>),
%%
%% %% Receive notifications
%% receive
%%     {barrel_change, <<"mydb">>, Change} ->
%%         io:format("Document ~s changed~n", [maps:get(id, Change)])
%% end,
%%
%% %% Unsubscribe when done
%% ok = barrel_docdb:unsubscribe(SubRef).
%% '''
%%
%% @param DbName The database name
%% @param Pattern MQTT-style path pattern to match
%% @returns `{ok, SubRef}' on success, `{error, invalid_pattern}' if pattern is invalid
%% @see unsubscribe/1
-spec subscribe(binary() | pid(), binary()) ->
    {ok, reference()} | {error, term()}.
subscribe(Db, Pattern) ->
    subscribe(Db, Pattern, #{}).

%% @doc Subscribe to document changes with options.
%%
%% Same as {@link subscribe/2} but with additional options.
%%
%% == Options ==
%% Currently no options are supported (reserved for future use).
%%
%% @param Db The database name or the pid returned by create_db/2
%% @param Pattern MQTT-style path pattern to match
%% @param Opts Options map (reserved for future use)
%% @returns `{ok, SubRef}' on success, `{error, invalid_pattern}' if pattern is invalid
%% @see subscribe/2
%% @see unsubscribe/1
-spec subscribe(binary() | pid(), binary(), map()) ->
    {ok, reference()} | {error, term()}.
subscribe(Db, Pattern, _Opts) ->
    case resolve_db_name(Db) of
        {ok, DbName} -> barrel_sub:subscribe(DbName, Pattern, self());
        {error, _} = Err -> Err
    end.

%% @doc Unsubscribe from document change notifications.
%%
%% Removes a subscription previously created with {@link subscribe/2} or
%% {@link subscribe/3}. After calling this function, no more notifications
%% will be received for the given subscription.
%%
%% == Example ==
%% ```
%% {ok, SubRef} = barrel_docdb:subscribe(<<"mydb">>, <<"users/#">>),
%% %% ... receive some notifications ...
%% ok = barrel_docdb:unsubscribe(SubRef).
%% '''
%%
%% @param SubRef The subscription reference returned by subscribe/2,3
%% @returns `ok'
%% @see subscribe/2
-spec unsubscribe(reference()) -> ok.
unsubscribe(SubRef) ->
    barrel_sub:unsubscribe(SubRef, self()).

%%====================================================================
%% Query Subscriptions
%%====================================================================

%% @doc Subscribe to document changes matching a query.
%%
%% Subscribes to document change notifications for documents that match
%% the specified query. Only documents that match the query conditions
%% will trigger notifications.
%%
%% Query subscriptions are optimized using path extraction - the full
%% query is only evaluated when a change affects paths referenced by
%% the query.
%%
%% == Example ==
%% ```
%% %% Subscribe to changes for user documents
%% Query = #{where => [{path, [<<"type">>], <<"user">>}]},
%% {ok, SubRef} = barrel_docdb:subscribe_query(<<"mydb">>, Query),
%%
%% %% Receive notifications
%% receive
%%     {barrel_query_change, <<"mydb">>, #{id := DocId, rev := Rev}} ->
%%         io:format("Document ~s changed~n", [DocId])
%% end,
%%
%% %% Unsubscribe when done
%% ok = barrel_docdb:unsubscribe_query(SubRef).
%% '''
%%
%% @param DbName The database name
%% @param Query Query specification (same format as barrel_query)
%% @returns `{ok, SubRef}' on success, `{error, Reason}' on failure
%% @see subscribe_query/3
%% @see unsubscribe_query/1
-spec subscribe_query(binary() | pid(), barrel_query:query_spec()) ->
    {ok, reference()} | {error, term()}.
subscribe_query(Db, Query) ->
    subscribe_query(Db, Query, #{}).

%% @doc Subscribe to document changes matching a query with options.
%%
%% Same as {@link subscribe_query/2} but with additional options.
%%
%% @param Db The database name or the pid returned by create_db/2
%% @param Query Query specification
%% @param Opts Options (reserved for future use)
%% @returns `{ok, SubRef}' on success, `{error, Reason}' on failure
%% @see subscribe_query/2
%% @see unsubscribe_query/1
-spec subscribe_query(binary() | pid(), barrel_query:query_spec(), map()) ->
    {ok, reference()} | {error, term()}.
subscribe_query(Db, Query, _Opts) ->
    case resolve_db_name(Db) of
        {ok, DbName} -> barrel_query_sub:subscribe(DbName, Query, self());
        {error, _} = Err -> Err
    end.

%% @doc Unsubscribe from query-based change notifications.
%%
%% Removes a query subscription previously created with
%% {@link subscribe_query/2} or {@link subscribe_query/3}.
%%
%% == Example ==
%% ```
%% {ok, SubRef} = barrel_docdb:subscribe_query(<<"mydb">>, Query),
%% %% ... receive some notifications ...
%% ok = barrel_docdb:unsubscribe_query(SubRef).
%% '''
%%
%% @param SubRef The subscription reference returned by subscribe_query/2,3
%% @returns `ok'
%% @see subscribe_query/2
-spec unsubscribe_query(reference()) -> ok.
unsubscribe_query(SubRef) ->
    barrel_query_sub:unsubscribe(SubRef).

%%====================================================================
%% Internal Functions
%%====================================================================

%% @private Extract a database name from a pid or binary, for metrics
%% labels. Falls back to <<"unknown">> when a pid cannot be resolved.
-spec db_name(binary() | pid()) -> binary().
db_name(Ref) ->
    case resolve_db_name(Ref) of
        {ok, Name} -> Name;
        {error, _} -> <<"unknown">>
    end.

%% @private Resolve a database reference (name or the pid returned by
%% create_db/2) to its name. A pid is reverse-looked-up in the registry;
%% a dead or non-database pid yields `{error, invalid_db_ref}' so that
%% name-only calls (subscribe, branch_db, ...) fail fast instead of
%% silently no-op'ing (see #4).
-spec resolve_db_name(binary() | pid()) ->
    {ok, binary()} | {error, invalid_db_ref}.
resolve_db_name(Name) when is_binary(Name) ->
    {ok, Name};
resolve_db_name(Pid) when is_pid(Pid) ->
    find_db_name(Pid, persistent_term:get());
resolve_db_name(_Other) ->
    {error, invalid_db_ref}.

find_db_name(_Pid, []) ->
    {error, invalid_db_ref};
find_db_name(Pid, [{{barrel_db, Name}, Pid} | _]) when is_binary(Name) ->
    {ok, Name};
find_db_name(Pid, [_ | Rest]) ->
    find_db_name(Pid, Rest).

%% @private Get database pid by name. A writer restarted by its
%% supervisor is found through barrel_db_watch until it registers.
-spec get_db(binary()) -> {ok, pid()} | {error, not_found | {db_failed, term()}}.
get_db(Name) when is_binary(Name) ->
    case persistent_term:get({barrel_db, Name}, undefined) of
        Pid when is_pid(Pid) ->
            case is_process_alive(Pid) of
                true -> {ok, Pid};
                false -> watched_db(Name)
            end;
        undefined ->
            watched_db(Name)
    end.

watched_db(Name) ->
    case barrel_db_watch:lookup(Name) of
        {ok, Pid} -> {ok, Pid};
        {failed, Reason} -> {error, {db_failed, Reason}};
        restarting -> {error, not_found};
        not_found -> {error, not_found}
    end.

%% @private get_db/1 for writes: a writer its supervisor is restarting
%% is `unavailable', not missing.
writer_db(Name) ->
    case persistent_term:get({barrel_db, Name}, undefined) of
        Pid when is_pid(Pid) ->
            case is_process_alive(Pid) of
                true -> {ok, Pid};
                false -> restarting_db(Name)
            end;
        undefined ->
            restarting_db(Name)
    end.

restarting_db(Name) ->
    case barrel_db_watch:lookup(Name) of
        {ok, Pid} -> {ok, Pid};
        {failed, Reason} -> {error, {db_failed, Reason}};
        restarting -> {error, unavailable};
        not_found -> {error, not_found}
    end.

%% @private Execute function with database pid
-spec with_db(binary() | pid(), fun((pid()) -> term())) -> term().
with_db(Pid, Fun) when is_pid(Pid) ->
    Fun(Pid);
with_db(Name, Fun) when is_binary(Name) ->
    case get_db(Name) of
        {ok, Pid} ->
            Fun(Pid);
        {error, _} = Error ->
            Error
    end.

%% @private with_db/2 for writes. A write that meets a restarting writer
%% returns an error instead of exiting the caller: `{error, unavailable}'
%% when the writer died or is between two lives, `{error, timeout}' when
%% it did not answer in time. Either way the write may have been
%% applied (a group commit writes before it replies), so retry with the
%% `_rev' or `_observed' you hold. Only exits from this database's
%% writer are caught; any other exit propagates.
-spec with_writer(binary() | pid(), fun((pid()) -> term())) -> term().
with_writer(Pid, Fun) when is_pid(Pid) ->
    writer_call(Pid, Fun);
with_writer(Name, Fun) when is_binary(Name) ->
    case writer_db(Name) of
        {ok, Pid} -> writer_call(Pid, Fun);
        {error, _} = Error -> Error
    end.

writer_call(Pid, Fun) ->
    try
        Fun(Pid)
    catch
        exit:{timeout, {gen_server, call, [Pid | _]}} -> {error, timeout};
        exit:{_Reason, {gen_server, call, [Pid | _]}} -> {error, unavailable}
    end.

%% @private Resolve the attachment store ref + db name for a handler.
%% The ref names the database (logical name, writer pid and epoch):
%% commits go through this writer, and streams fail once it is gone.
with_att(Db, Fun) ->
    with_db(Db, fun(Pid) ->
        {ok, AttRef} = barrel_db_server:get_att_ref(Pid),
        {ok, Info} = barrel_db_server:info(Pid),
        DbName = maps:get(name, Info),
        att_call(Fun, att_ctx(AttRef, Pid, DbName), DbName)
    end).

att_ctx(AttRef, Pid, DbName) ->
    AttRef#{db => #{name => DbName, pid => Pid,
                    epoch => persistent_term:get({barrel_writer, DbName},
                                                 undefined)}}.

%% @private Like with_att/2 for attachment writes: a read-only database
%% refuses them (the writer refuses their commits too).
with_att_write(Db, Fun) ->
    with_writer(Db, fun(Pid) ->
        {ok, AttRef} = barrel_db_server:get_att_ref(Pid),
        case barrel_db_server:info(Pid) of
            {ok, #{read_only := true}} ->
                {error, read_only};
            {ok, #{name := DbName}} ->
                att_call(Fun, att_ctx(AttRef, Pid, DbName), DbName)
        end
    end).

%% The call runs in the caller with the store the database handed out; a
%% close in between leaves it a closed handle, and RocksDB raises badarg.
%% The database unregisters before closing its stores, so a badarg once
%% it is gone is the close: the missing-database error, as for document
%% reads (barrel_docdb_reader). Any other badarg is a bug and propagates.
att_call(Fun, AttRef, DbName) ->
    try
        Fun(AttRef, DbName)
    catch
        error:badarg:Stack ->
            case get_db(DbName) of
                {error, _} = Err -> Err;
                {ok, _Pid} -> erlang:raise(error, badarg, Stack)
            end
    end.

%% @private Resolve the store ref for caller-side reads when Db is a name.
%%
%% Reads go straight to RocksDB via the `{barrel_store, Name}' registry
%% published by barrel_db_server (same pattern as barrel_doc_body_store),
%% skipping the writer process. Returns `undefined' for pids or when the
%% database is not open; callers then fall back to the server path, which
%% yields the usual `{error, not_found}'.
-spec reader_store(binary() | pid()) ->
    {ok, barrel_store_rocksdb:db_ref()} | undefined.
reader_store(Name) when is_binary(Name) ->
    case persistent_term:get({barrel_store, Name}, undefined) of
        undefined -> undefined;
        StoreRef -> {ok, StoreRef}
    end;
reader_store(_Pid) ->
    undefined.
