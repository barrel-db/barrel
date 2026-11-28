%%%-------------------------------------------------------------------
%%% @doc Barrel: the embeddable edge database.
%%%
%%% Composes the document layer (`barrel_docdb') and the vector layer
%%% (`barrel_vectordb') behind one API. A barrel database is a docdb database
%%% plus a vectordb store that share a name and a single id space: a document,
%%% its attachments (blobs), and its vector are all addressed by the same id.
%%% Blobs are docdb attachments; their storage backend is pluggable per database
%%% via the docdb `barrel_att_backend' seam.
%%%
%%% {@link open/2} returns a handle used by the rest of this module. Each
%%% underlying application stays usable on its own; barrel adds no storage
%%% of its own, it only coordinates the layers.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel).

%% Lifecycle
-export([
    open/1,
    open/2,
    close/1,
    delete/1,
    branch/2,
    branch/3,
    merge/1,
    merge/2,
    info/1,
    backup/2,
    backup/3,
    restore/2,
    restore/3
]).

%% Documents (barrel_docdb)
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
    delete_docs/2,
    find/2,
    find/3
]).

%% BQL (documents + table functions over the vector store)
-export([
    query/2,
    query/3,
    query_fold/5,
    explain_query/2,
    explain_query/3,
    subscribe_query/2,
    subscribe_query/3,
    unsubscribe_query/1
]).

%% Attachments / blobs (barrel_docdb; backend pluggable per database)
-export([
    put_attachment/4,
    put_attachment/5,
    get_attachment/3,
    delete_attachment/3,
    list_attachments/2,
    attachment_info/3
]).

%% Attachment streaming
-export([
    open_attachment_reader/3,
    read_attachment/1,
    close_attachment_reader/1,
    open_attachment_writer/4,
    write_attachment/2,
    finish_attachment/1,
    abort_attachment/1
]).

%% Changes feed (barrel_docdb)
-export([
    changes/2,
    history/1,
    history/2,
    doc_versions/2,
    version_body/3,
    version_body/4,
    history_floor/1,
    changes/3,
    subscribe/2,
    subscribe/3,
    subscribe_ack/2,
    subscribe_stop/1,
    hlc_encode/1,
    hlc_decode/1
]).

%% Vectors (barrel_vectordb)
-export([
    vector_add/4,
    vector_add/5,
    vector_add_batch/2,
    vector_get/2,
    vector_delete/2,
    search/3,
    search_vector/3,
    search_bm25/3,
    search_hybrid/3,
    vector_stats/1
]).

%% Embedding through the database's own embedder
-export([
    embed/2,
    embed_batch/2,
    embedder_info/1,
    embedding_fingerprint/3
]).

-export_type([db/0, db_name/0]).

%% Outbox tag carried by every record-mode write (and, via docdb
%% config, by replication-applied writes); consumed by the record
%% indexer.
-define(EMBED_TAG, <<"embed">>).

%% Local doc holding the persisted embedding policy.
-define(POLICY_DOC, <<"_barrel/embedding">>).

-type db() :: #{
    name := binary(),
    docdb := binary(),
    %% absent on a plain database opened with `vectordb => none'
    vstore => binary(),
    read_only => true,
    embedding => barrel_embedding_policy:policy(),
    embed => term(),
    dimensions => pos_integer(),
    encryption => barrel_keyprovider:spec()
}.
%% Handle for a composed barrel database. Treat it as opaque: names are
%% binaries internally (atoms are accepted at every API entry and
%% normalized, so dynamic database names never grow the atom table).
%% The optional `embedding', `embed', and `dimensions' fields are
%% present on record-mode databases (opened with the `embedding'
%% option): the validated policy, barrel's barrel_embed state, and
%% the resolved vector dimension. `encryption' carries the spec the
%% database was opened with (branches inherit it).

-type db_name() :: atom() | binary().

-type stream() :: term().
%% Opaque attachment read/write stream handle.

%%====================================================================
%% Lifecycle
%%====================================================================

%% @doc Open a composed barrel database with default options.
-spec open(db_name()) -> {ok, db()} | {error, term()}.
open(Name) ->
    open(Name, #{}).

%% @doc Open a composed barrel database.
%%
%% `Opts' may carry `docdb => map()' (passed to {@link barrel_docdb:create_db/2},
%% including `att_opts' to choose an attachment backend) and `vectordb => map()'
%% (a {@link barrel_vectordb} store config; its `name' is set from `Name'). Opens
%% the docdb database if it exists, otherwise creates it, then starts the vectordb
%% store.
%%
%% `embedding => PolicyMap' opens the database in RECORD MODE: writes are
%% tagged for asynchronous vector indexing driven by the database's
%% embedding policy (see {@link barrel_embedding_policy}), the vector
%% store keeps only vectors and indexes (text/metadata read through the
%% record's documents), and BM25 defaults to the disk backend so it
%% survives restarts. Without the option, behavior is unchanged.
%%
%% `encryption => disabled | default | #{provider => Mod}' encrypts the
%% WHOLE logical database at rest under one key: the docdb stores take
%% it as-is, and barrel resolves the key once (on the docdb
%% keyspace, so a branch resolves its parent's key) and hands it to the
%% vector store. Runtime config: pass it again on every open. Branches
%% inherit the spec from the parent handle.
%%
%% `read_only => true' opens both stores read only: every write returns
%% `{error, read_only}', record mode persists no policy and starts no
%% indexer. `embedding => stored' opens record mode with the policy the
%% database persisted (used for imported copies).
-spec open(db_name(), map()) -> {ok, db()} | {error, term()}.
open(Name, Opts0) when (is_atom(Name) orelse is_binary(Name)),
                       is_map(Opts0) ->
    DbBin = to_name(Name),
    Opts = read_only_opts(Opts0),
    case {maps:get(embedding, Opts, undefined), maps:get(vectordb, Opts, #{})} of
        {undefined, none} -> open_docs_only(DbBin, Opts);
        {undefined, _} -> open_plain(DbBin, Opts);
        {_, none} -> {error, {invalid_option, vectordb}};
        {stored, _} -> open_stored(DbBin, Opts);
        {PolicyMap, _} -> open_record(DbBin, Opts, PolicyMap)
    end.

%% `read_only => true' reaches both stores: docdb and vectordb refuse
%% writes, record mode persists no policy and runs no indexer.
read_only_opts(#{read_only := true} = Opts) ->
    Opts#{docdb => (maps:get(docdb, Opts, #{}))#{read_only => true},
          vectordb => read_only_vec(maps:get(vectordb, Opts, #{}))};
read_only_opts(Opts) ->
    maps:remove(read_only, Opts).

read_only_vec(none) -> none;
read_only_vec(VecConfig) -> VecConfig#{read_only => true}.

%% `vectordb => none': the document store only. Vector calls answer
%% `{error, no_vector_store}'.
open_docs_only(DbBin, Opts) ->
    EncSpec = maps:get(encryption, Opts, disabled),
    DocOpts = put_encryption(maps:get(docdb, Opts, #{}), EncSpec),
    case ensure_docdb(DbBin, DocOpts) of
        {ok, _DbPid} ->
            {ok, with_read_only(Opts, with_encryption(#{name => DbBin,
                                                        docdb => DbBin},
                                                      EncSpec))};
        {error, _} = Err ->
            Err
    end.

%% `embedding => stored' opens record mode with the policy persisted in
%% the database (an imported copy carries its source's policy).
open_stored(DbBin, Opts) ->
    EncSpec = maps:get(encryption, Opts, disabled),
    DocOpts = put_encryption(maps:get(docdb, Opts, #{}), EncSpec),
    case ensure_docdb(DbBin, DocOpts) of
        {ok, _} ->
            case barrel_docdb:get_local_doc(DbBin, ?POLICY_DOC) of
                {ok, #{<<"policy">> := Bin}} ->
                    Policy = binary_to_term(Bin, [safe]),
                    open_record(DbBin, Opts, Policy);
                {error, not_found} ->
                    _ = barrel_docdb:close_db(DbBin),
                    {error, no_stored_policy}
            end;
        {error, _} = Err ->
            Err
    end.

%% @private Today's composed open, plus encryption threading.
open_plain(DbBin, Opts) ->
    EncSpec = maps:get(encryption, Opts, disabled),
    DocOpts = put_encryption(maps:get(docdb, Opts, #{}), EncSpec),
    case ensure_docdb(DbBin, DocOpts) of
        {ok, _DbPid} ->
            VecConfig0 = with_vec_path(DbBin, maps:get(vectordb, Opts, #{})),
            case vec_crypto_config(DbBin, EncSpec, VecConfig0) of
                {ok, VecConfig} ->
                    case start_vstore(VecConfig#{name => DbBin},
                                      maps:get(store_supervised, Opts, false)) of
                        {ok, _StorePid} ->
                            {ok, with_read_only(
                                   Opts,
                                   with_encryption(#{name => DbBin,
                                                     docdb => DbBin,
                                                     vstore => DbBin},
                                                   EncSpec))};
                        {error, _} = VErr ->
                            _ = barrel_docdb:close_db(DbBin),
                            VErr
                    end;
                {error, _} = CErr ->
                    _ = barrel_docdb:close_db(DbBin),
                    CErr
            end;
        {error, _} = Err ->
            Err
    end.

%% @private Record-mode open: validate the policy, resolve the vector
%% dimension, init barrel's embedder, persist the policy, and start
%% the vector store with the read-through docstore adapter.
open_record(DbBin, Opts, PolicyMap) ->
    case barrel_embedding_policy:validate(PolicyMap) of
        {ok, Policy} ->
            do_open_record(DbBin, Opts, Policy);
        {error, _} = Err ->
            Err
    end.

do_open_record(DbBin, Opts, Policy) ->
    %% Replicated arrivals must reach the indexer too: docdb tags
    %% replication-applied writes with the embed tag (docdb stays
    %% ignorant of why). Note: a docdb already running as plain in this
    %% VM keeps its config; runtime config update is a follow-up.
    EncSpec = maps:get(encryption, Opts, disabled),
    DocOpts0 = maps:get(docdb, Opts, #{}),
    DocOpts = put_encryption(DocOpts0#{outbox_tags_on_replication => [?EMBED_TAG]},
                             EncSpec),
    case resolve_dimension(Policy, maps:get(vectordb, Opts, #{})) of
        {ok, Dim} ->
            case ensure_docdb(DbBin, DocOpts) of
                {ok, _DbPid} ->
                    VecConfig0 = with_vec_path(DbBin, maps:get(vectordb, Opts, #{})),
                    ok = maybe_persist_policy(Opts, DbBin, Policy),
                    case vec_crypto_config(DbBin, EncSpec, VecConfig0) of
                        {ok, VecConfig1} ->
                            do_open_record_stores(DbBin, Policy, Dim,
                                                  VecConfig0, VecConfig1,
                                                  EncSpec, Opts);
                        {error, _} = CErr ->
                            _ = barrel_docdb:close_db(DbBin),
                            CErr
                    end;
                {error, _} = Err ->
                    Err
            end;
        {error, _} = Err ->
            Err
    end.

do_open_record_stores(DbBin, Policy, Dim, VecConfig0, VecConfig1,
                      EncSpec, Opts) ->
    Supervised = maps:get(store_supervised, Opts, false),
    case init_embed(Policy, Dim) of
        {ok, EmbedState} ->
            VecConfig = VecConfig1#{
                name => DbBin,
                dimension => Dim,
                %% Memory BM25 cannot rebuild without a
                %% text CF; record mode defaults to disk.
                bm25_backend =>
                    maps:get(bm25_backend, VecConfig0, disk),
                docstore => {barrel_record_docstore,
                             #{db => DbBin, policy => Policy}}
            },
            case start_vstore(VecConfig, Supervised) of
                {ok, _StorePid} ->
                    case record_side(Opts, DbBin, Policy, EmbedState,
                                     Dim) of
                        ok ->
                            {ok, with_read_only(
                                   Opts,
                                   with_encryption(#{name => DbBin,
                                                     docdb => DbBin,
                                                     vstore => DbBin,
                                                     embedding => Policy,
                                                     embed => EmbedState,
                                                     dimensions => Dim},
                                                   EncSpec))};
                        {error, _} = IErr ->
                            _ = barrel_vectordb:stop(DbBin),
                            ok = barrel_embed:release(EmbedState),
                            _ = barrel_docdb:close_db(DbBin),
                            IErr
                    end;
                {error, _} = VErr ->
                    ok = barrel_embed:release(EmbedState),
                    _ = barrel_docdb:close_db(DbBin),
                    VErr
            end;
        {error, _} = EErr ->
            _ = barrel_docdb:close_db(DbBin),
            EErr
    end.

%% @doc Close a composed barrel database (indexer, then vector store,
%% then document database).
-spec close(db()) -> ok | {error, term()}.
close(#{name := Name, docdb := DbBin, vstore := Store} = Db) ->
    ok = stop_record(Name, Db),
    _ = barrel_vectordb:stop(Store),
    barrel_docdb:close_db(DbBin);
close(#{docdb := DbBin}) ->
    barrel_docdb:close_db(DbBin).

%% @doc Fork a composed database into a branch (timeline). The docdb
%% forks instantly (at now, or rewound to a past HLC with
%% `at => HlcT'); the branch opens as its own composed database with a
%% FRESH vector store. Plain databases do not carry vectors across the
%% fork in v1 (they live only in the vector store; re-add or reindex
%% on the branch). Record-mode branches backfill from the embeddings
%% stored in doc bodies, see barrel_record_backfill.
%%
%% Opts: at (now | HlcT), docdb (branch docdb overrides), vectordb
%% (branch vector store config, e.g. db_path), backfill (record mode:
%% sync | none).
-spec branch(db(), db_name()) -> {ok, db()} | {error, term()}.
branch(Db, BranchName) ->
    branch(Db, BranchName, #{}).

-spec branch(db(), db_name(), map()) -> {ok, db()} | {error, term()}.
branch(#{docdb := ParentBin} = Db, BranchName, Opts)
        when (is_atom(BranchName) orelse is_binary(BranchName)),
             is_map(Opts) ->
    BranchBin = to_name(BranchName),
    DocOpts = maps:get(docdb, Opts, #{}),
    BranchOpts = DocOpts#{at => maps:get(at, Opts, now)},
    case barrel_docdb:branch_db(ParentBin, BranchBin, BranchOpts) of
        {ok, _Pid} ->
            case open_branch(Db, BranchBin, Opts) of
                {ok, _} = Ok ->
                    Ok;
                {error, _} = OpenErr ->
                    _ = barrel_docdb:delete_db(BranchBin),
                    OpenErr
            end;
        {error, _} = Err ->
            Err
    end.

%% @private The branch's barrel side: a fresh vector store; record
%% mode re-applies the parent's policy and backfills the index from
%% the embeddings stored in doc bodies (see barrel_record_backfill).
open_branch(#{embedding := Policy} = Db, BranchBin, Opts) ->
    OpenOpts = with_encryption(#{embedding => Policy,
                                 vectordb => maps:get(vectordb, Opts, #{}),
                                 docdb => maps:get(docdb, Opts, #{})},
                               maps:get(encryption, Db, disabled)),
    case open(BranchBin, OpenOpts) of
        {ok, #{docdb := BranchBin, vstore := VStore,
               embedding := BranchPolicy, embed := Embed,
               dimensions := Dim} = Branch} ->
            case maps:get(backfill, Opts, sync) of
                none ->
                    {ok, Branch};
                sync ->
                    case barrel_record_backfill:run(#{
                             db => BranchBin, vstore => VStore,
                             policy => BranchPolicy, embed => Embed,
                             dimensions => Dim}) of
                        {ok, _Report} ->
                            {ok, Branch};
                        {error, Reason} ->
                            _ = close(Branch),
                            {error, {backfill_failed, Reason}}
                    end
            end;
        {error, _} = Err ->
            Err
    end;
open_branch(Db, BranchBin, Opts) ->
    open(BranchBin,
         with_encryption(#{vectordb => maps:get(vectordb, Opts,
                                                branch_vec(Db)),
                           docdb => maps:get(docdb, Opts, #{})},
                         maps:get(encryption, Db, disabled))).

%% A branch of a database without a vector store has none either.
branch_vec(#{vstore := _}) -> #{};
branch_vec(_DocsOnly) -> none.

%% @doc Back up a database into `Dir', which must not exist, while it
%% stays open: its documents, and in plain mode its vector store. A
%% record-mode backup carries no vectors; the restore rebuilds them from
%% the stored embeddings. See barrel_backup.
-spec backup(db(), file:filename_all()) -> {ok, map()} | {error, term()}.
backup(Db, Dir) ->
    backup(Db, Dir, #{}).

-spec backup(db() | db_name(), file:filename_all(), map()) ->
    {ok, map()} | {error, term()}.
backup(Db, Dir, Opts) ->
    barrel_backup:backup(Db, Dir, Opts).

%% @doc Restore a backup as database `Name' and open it. Pass the open
%% options the database needs (`vectordb' config, `encryption'). The
%% restored database is a new author. See barrel_backup:restore/3.
-spec restore(file:filename_all(), db_name()) -> {ok, db()} | {error, term()}.
restore(Dir, Name) ->
    restore(Dir, Name, #{}).

-spec restore(file:filename_all(), db_name(), map()) -> {ok, db()} | {error, term()}.
restore(Dir, Name, Opts) ->
    barrel_backup:restore(Dir, Name, Opts).

%% @doc Merge a branch's edits back into its parent (see
%% barrel_docdb:merge_branch/2). When the parent is a record-mode
%% database open in this VM, its indexer is nudged so merged docs
%% embed promptly (the outbox entries exist either way).
-spec merge(db()) -> {ok, map()} | {error, term()}.
merge(Db) ->
    merge(Db, #{}).

-spec merge(db(), map()) -> {ok, map()} | {error, term()}.
merge(#{docdb := BranchBin}, Opts) ->
    case barrel_docdb:merge_branch(BranchBin, Opts) of
        {ok, _Report} = Ok ->
            _ = case barrel_docdb:db_info(BranchBin) of
                {ok, #{parent := Parent}} ->
                    barrel_record_indexer:nudge(Parent);
                _ ->
                    ok
            end,
            Ok;
        {error, _} = Err ->
            Err
    end.

%% @doc Delete a composed barrel database: stop the indexer, destroy
%% the vector store (handles closed, directory removed), and delete
%% the document database's files.
-spec delete(db()) -> ok | {error, term()}.
delete(#{name := Name, docdb := DbBin, vstore := Store} = Db) ->
    ok = stop_record(Name, Db),
    _ = barrel_vectordb:destroy(Store),
    barrel_docdb:delete_db(DbBin);
delete(#{docdb := DbBin}) ->
    barrel_docdb:delete_db(DbBin).

%% Record mode: stop the indexer, then release the embedder (a local
%% model process is shared and stops with its last database).
stop_record(Name, #{embedding := _, embed := Embed}) ->
    _ = barrel_record_sup:stop_indexer(Name),
    barrel_embed:release(Embed);
stop_record(_Name, _PlainDb) ->
    ok.

%% @doc Database metadata.
-spec info(db()) -> {ok, map()} | {error, term()}.
info(#{docdb := DbBin} = Db) ->
    case barrel_docdb:db_info(DbBin) of
        {ok, Info} ->
            Info1 = case Db of
                #{embedding := Policy, dimensions := Dim} ->
                    Info#{embedding => Policy, dimensions => Dim};
                _ ->
                    Info
            end,
            {ok, with_embedder(Db, Info1)};
        {error, _} = Err ->
            Err
    end.

%% @private The embedder identity under `embedder' in info/1; none
%% without a vector store.
with_embedder(#{vstore := _} = Db, Info) ->
    {ok, Emb} = embedder_info(Db),
    Info#{embedder => maps:with([provider, model, revision, dimensions,
                                 distance, preprocessing, fingerprint], Emb)};
with_embedder(_DocsOnly, Info) ->
    Info.

%% @private Dimension and distance metric of the vector index.
vector_space(Store) ->
    {ok, Stats} = barrel_vectordb:stats(Store),
    {maps:get(dimension, Stats, undefined), distance_of(Stats)}.

distance_of(#{index := #{config := #{distance_fn := D}}}) -> D;
distance_of(#{index := #{distance_fn := D}}) -> D;
distance_of(#{config := #{backend := diskann} = Config}) ->
    maps:get(distance_fn, maps:get(diskann, Config, #{}), cosine);
distance_of(_Stats) -> undefined.

%%====================================================================
%% Documents (barrel_docdb)
%%====================================================================

%% @doc Create or update a document.
%% On record-mode databases the write is tagged for async vector
%% indexing (same signature, policy applied transparently).
-spec put_doc(db(), map()) -> {ok, map()} | {error, term()}.
put_doc(Db, Doc) ->
    put_doc(Db, Doc, #{}).

%% @doc Create or update a document with options.
%% On record-mode databases: `vector => Vector' supplies an explicit
%% embedding (skips the embedder, indexed synchronously); a policy in
%% sync mode embeds before returning (read-your-write search). Both
%% fail the put on embed/dimension errors BEFORE writing; failures after
%% the document committed are healed by the indexer.
-spec put_doc(db(), map(), map()) -> {ok, map()} | {error, term()}.
put_doc(#{docdb := DbBin} = Db, Doc, Opts) ->
    case sync_action(Db, Doc, Opts) of
        async ->
            Result = barrel_docdb:put_doc(DbBin, Doc, record_write_opts(Db, Opts)),
            ok = nudge_indexer(Db, Result),
            Result;
        {sync, ExplicitVector} ->
            put_doc_sync(Db, Doc, maps:remove(vector, Opts), ExplicitVector);
        {error, _} = Err ->
            Err
    end.

%% @doc Create or update multiple documents in one batch.
%% Returns a result per input document, in order.
-spec put_docs(db(), [map()]) -> [{ok, map()} | {error, term()}].
put_docs(Db, Docs) ->
    put_docs(Db, Docs, #{}).

%% @doc Create or update multiple documents in one batch, with options.
%% On a sync-mode record database the batch embeds (embed_batch) before
%% writing and indexes before returning; an embed failure fails the
%% whole batch with nothing written.
-spec put_docs(db(), [map()], map()) -> [{ok, map()} | {error, term()}] | {error, term()}.
put_docs(#{docdb := DbBin} = Db, Docs, Opts) ->
    case validate_batch_embeddings(Db, Docs) of
        ok ->
            case batch_mode(Db) of
                sync ->
                    put_docs_sync(Db, Docs, Opts);
                async ->
                    %% Per-doc _embedding fields persist and are picked up
                    %% by the indexer; the vector opt is single-put only.
                    Results = barrel_docdb:put_docs(
                        DbBin, Docs, record_write_opts(Db, Opts)),
                    ok = nudge_indexer(Db, ok),
                    Results
            end;
        {error, _} = Err ->
            Err
    end.

%% @doc Get a document by id.
-spec get_doc(db(), binary()) -> {ok, map()} | {error, term()}.
get_doc(#{docdb := DbBin}, DocId) ->
    barrel_docdb:get_doc(DbBin, DocId).

%% @doc Get a document by id with options.
-spec get_doc(db(), binary(), map()) -> {ok, map()} | {ok, binary(), map()} | {error, term()}.
get_doc(#{docdb := DbBin}, DocId, Opts) ->
    barrel_docdb:get_doc(DbBin, DocId, Opts).

%% @doc Get multiple documents by id in one batch.
%% Returns a result per input id, in order.
-spec get_docs(db(), [binary()]) ->
    [{ok, map()} | {error, term()}] | {error, term()}.
get_docs(#{docdb := DbBin}, DocIds) ->
    barrel_docdb:get_docs(DbBin, DocIds).

%% @doc Get multiple documents by id in one batch, with options.
-spec get_docs(db(), [binary()], map()) ->
    [{ok, map()} | {error, term()}] | {error, term()}.
get_docs(#{docdb := DbBin}, DocIds, Opts) ->
    barrel_docdb:get_docs(DbBin, DocIds, Opts).

%% @doc Delete a document by id.
%% On record-mode databases the delete is tagged so the indexer removes
%% the document's vector; in sync mode the vector is removed before
%% returning.
-spec delete_doc(db(), binary()) -> {ok, map()} | {error, term()}.
delete_doc(Db, DocId) ->
    delete_doc(Db, DocId, #{}).

%% @doc Delete a document by id with options (e.g. `provenance').
-spec delete_doc(db(), binary(), map()) -> {ok, map()} | {error, term()}.
delete_doc(#{docdb := DbBin} = Db, DocId, Opts) ->
    case sync_action(Db, #{}, #{}) of
        {sync, undefined} ->
            WriteOpts = record_write_opts(Db, Opts#{return_hlc => true}),
            case barrel_docdb:delete_doc(DbBin, DocId, WriteOpts) of
                {ok, Result} ->
                    ok = sync_index(Db, maps:get(<<"id">>, Result), deindex,
                                    maps:get(hlc, Result)),
                    {ok, maps:remove(hlc, Result)};
                {error, _} = Err ->
                    Err
            end;
        _ ->
            Result = barrel_docdb:delete_doc(DbBin, DocId,
                                             record_write_opts(Db, Opts)),
            ok = nudge_indexer(Db, Result),
            Result
    end.

%% @doc Delete multiple documents by id. docdb has no bulk delete, so this maps
%% over {@link delete_doc/2} and returns a result per id, in order.
-spec delete_docs(db(), [binary()]) -> [{ok, map()} | {error, term()}].
delete_docs(Db, DocIds) ->
    [delete_doc(Db, DocId) || DocId <- DocIds].

%% @doc Run a declarative query.
-spec find(db(), map()) -> {ok, [map()], map()} | {error, term()}.
find(#{docdb := DbBin}, Query) ->
    barrel_docdb:find(DbBin, Query).

%% @doc Run a declarative query with options.
-spec find(db(), map(), map()) -> {ok, [map()], map()} | {error, term()}.
find(#{docdb := DbBin}, Query, Opts) ->
    barrel_docdb:find(DbBin, Query, Opts).

%%====================================================================
%% BQL
%%====================================================================

%% @doc Run a BQL query (see barrel_bql). Unlike
%% barrel_docdb:query/2, table-function sources (vector_top_k,
%% bm25_top_k, hybrid_top_k) execute here, joined back to their
%% documents. SUBSCRIBE queries need subscribe_query (live queries).
-spec 'query'(db(), binary() | string()) ->
    {ok, [map()], map()} | {error, term()}.
'query'(Db, Bql) ->
    'query'(Db, Bql, #{}).

%% @doc Run a BQL query with options: params (a map for $name
%% placeholders), chunk_size / continuation (streamable queries), and
%% overfetch (table functions, default 3).
-spec 'query'(db(), binary() | string(), map()) ->
    {ok, [map()], map()} | {error, term()}.
'query'(Db, Bql, Opts) ->
    case compile_bql(Bql, Opts) of
        {ok, Plan} ->
            barrel_bql_query:run(Db, Plan, maps:remove(params, Opts));
        {error, _} = Error ->
            Error
    end.

%% @doc Fold BQL rows without materializing the full result.
%% Fun(Row, Acc) -> {ok, Acc} | {stop, Acc} | {stop_before, Acc}:
%% `stop' consumes the row, `stop_before' does not, so a registered
%% source's continuation resumes after or at it. Reading a registered
%% source, one deadline bounds the whole call (`deadline', `timeout_ms'
%% or the source's default); reaching it returns `{timeout, Acc, Meta}'.
-spec query_fold(db(), binary() | string(), map(),
                 fun((map(), term()) -> {ok, term()} | {stop, term()} | {stop_before, term()}),
                 term()) ->
    {ok, term(), map()} | {timeout, term(), map()} | {error, term()}.
query_fold(Db, Bql, Opts, Fun, Acc) ->
    case compile_bql(Bql, Opts) of
        {ok, Plan} ->
            barrel_bql_query:fold(Db, Plan, maps:remove(params, Opts),
                                  Fun, Acc);
        {error, _} = Error ->
            Error
    end.

%% @doc Explain a BQL query: source, streamability, warnings, and the
%% engine's index strategy for collection queries.
-spec explain_query(db(), binary() | string()) ->
    {ok, map()} | {error, term()}.
explain_query(Db, Bql) ->
    explain_query(Db, Bql, #{}).

-spec explain_query(db(), binary() | string(), map()) ->
    {ok, map()} | {error, term()}.
explain_query(Db, Bql, Opts) ->
    case compile_bql(Bql, Opts) of
        {ok, Plan} -> barrel_bql_query:explain(Db, Plan);
        {error, _} = Error -> Error
    end.

%% @doc Start a live query for a BQL SUBSCRIBE statement. The initial
%% snapshot and add/change/remove deltas are pushed to the owner
%% process (default: the caller); see barrel_bql_live for the message
%% shapes. Returns an opaque subscription for unsubscribe_query/1;
%% monitor its pid for crash signals. Owner death tears the query
%% down.
-spec subscribe_query(db(), binary() | string()) ->
    {ok, #{ref := reference(), pid := pid()}} | {error, term()}.
subscribe_query(Db, Bql) ->
    subscribe_query(Db, Bql, #{}).

%% @doc Like subscribe_query/2 with options: params, owner.
-spec subscribe_query(db(), binary() | string(), map()) ->
    {ok, #{ref := reference(), pid := pid()}} | {error, term()}.
subscribe_query(Db, Bql, Opts) ->
    case compile_bql(Bql, Opts) of
        {ok, Plan} ->
            barrel_bql_query:subscribe_plan(Db, Plan,
                                            maps:with([owner], Opts));
        {error, _} = Error ->
            Error
    end.

%% @doc Stop a live query. Idempotent.
-spec unsubscribe_query(#{ref := reference(), pid := pid()}) -> ok.
unsubscribe_query(#{pid := Pid}) ->
    try gen_server:call(Pid, stop)
    catch exit:_ -> ok
    end.

compile_bql(Bql, Opts) ->
    barrel_bql:compile(Bql, #{params => maps:get(params, Opts, #{})}).

%%====================================================================
%% Attachments / blobs (barrel_docdb)
%%====================================================================

%% @doc Store a document attachment.
-spec put_attachment(db(), binary(), binary(), binary()) -> {ok, map()} | {error, term()}.
put_attachment(#{docdb := DbBin}, DocId, AttName, Data) ->
    barrel_docdb:put_attachment(DbBin, DocId, AttName, Data).

%% @doc Store a document attachment with options (create_only,
%% expected_etag, content_type, ...; see barrel_docdb:put_attachment/5).
-spec put_attachment(db(), binary(), binary(), binary(), map()) ->
    {ok, map()} | {ok, ignored} | {error, term()}.
put_attachment(#{docdb := DbBin}, DocId, AttName, Data, Opts) ->
    barrel_docdb:put_attachment(DbBin, DocId, AttName, Data, Opts).

%% @doc Fetch a document attachment.
-spec get_attachment(db(), binary(), binary()) -> {ok, binary()} | {error, term()}.
get_attachment(#{docdb := DbBin}, DocId, AttName) ->
    barrel_docdb:get_attachment(DbBin, DocId, AttName).

%% @doc Delete a document attachment.
-spec delete_attachment(db(), binary(), binary()) -> ok | {error, term()}.
delete_attachment(#{docdb := DbBin}, DocId, AttName) ->
    barrel_docdb:delete_attachment(DbBin, DocId, AttName).

%% @doc List a document's attachment names.
-spec list_attachments(db(), binary()) -> [binary()].
list_attachments(#{docdb := DbBin}, DocId) ->
    barrel_docdb:list_attachments(DbBin, DocId).

%% @doc Get attachment metadata (content type, length, digest).
-spec attachment_info(db(), binary(), binary()) -> {ok, map()} | {error, term()}.
attachment_info(#{docdb := DbBin}, DocId, AttName) ->
    barrel_docdb:get_attachment_info(DbBin, DocId, AttName).

%%====================================================================
%% Attachment streaming (barrel_docdb)
%%====================================================================

%% @doc Open a streaming reader for an attachment.
-spec open_attachment_reader(db(), binary(), binary()) -> {ok, stream()} | {error, term()}.
open_attachment_reader(#{docdb := DbBin}, DocId, AttName) ->
    barrel_docdb:open_attachment_stream(DbBin, DocId, AttName).

%% @doc Read the next chunk from an attachment reader.
-spec read_attachment(stream()) -> {ok, binary(), stream()} | eof | {error, term()}.
read_attachment(Stream) ->
    barrel_docdb:read_attachment_chunk(Stream).

%% @doc Close an attachment reader.
-spec close_attachment_reader(stream()) -> ok.
close_attachment_reader(Stream) ->
    barrel_docdb:close_attachment_stream(Stream).

%% @doc Open a streaming writer for an attachment.
-spec open_attachment_writer(db(), binary(), binary(), binary()) ->
    {ok, stream()} | {error, term()}.
open_attachment_writer(#{docdb := DbBin}, DocId, AttName, ContentType) ->
    barrel_docdb:open_attachment_writer(DbBin, DocId, AttName, ContentType).

%% @doc Write a chunk to an attachment writer.
-spec write_attachment(stream(), binary()) -> {ok, stream()} | {error, term()}.
write_attachment(Writer, Data) ->
    barrel_docdb:write_attachment_chunk(Writer, Data).

%% @doc Finalise an attachment writer.
-spec finish_attachment(stream()) -> {ok, map()} | {error, term()}.
finish_attachment(Writer) ->
    barrel_docdb:finish_attachment_writer(Writer).

%% @doc Abort an attachment writer.
-spec abort_attachment(stream()) -> ok.
abort_attachment(Writer) ->
    barrel_docdb:abort_attachment_writer(Writer).

%%====================================================================
%% Changes feed (barrel_docdb)
%%====================================================================

%% @doc Get changes since an HLC timestamp (`first' for all).
-spec changes(db(), term()) -> {ok, [map()], term()}.
changes(#{docdb := DbBin}, Since) ->
    barrel_docdb:get_changes(DbBin, Since).

%% @doc Get changes since an HLC timestamp, with options.
-spec changes(db(), term(), map()) -> {ok, [map()], term()}.
changes(#{docdb := DbBin}, Since, Opts) ->
    barrel_docdb:get_changes(DbBin, Since, Opts).

%% @doc The retained history log, oldest first: one entry per applied
%% write within the retention window (see barrel_history). Entries
%% carry hlc, id, version, deleted, cause, vv, and provenance when the
%% write recorded it.
-spec history(db()) -> {ok, [barrel_history:entry()]} | {error, term()}.
history(Db) ->
    history(Db, #{}).

%% @doc Like {@link history/1} with options: `from'/`to' (HLC bounds),
%% `limit' (bounds the SCAN, not the matches), and `id' (keep only one
%% document's entries; applied while scanning, so combined with `limit'
%% fewer than `limit' entries can return).
-spec history(db(), map()) ->
    {ok, [barrel_history:entry()]} | {error, term()}.
history(#{docdb := DbBin}, Opts) ->
    IdFilter = maps:get(id, Opts, undefined),
    FoldOpts = maps:with([from, to, limit], Opts),
    Fun = fun(Entry, Acc) ->
        case IdFilter =:= undefined
             orelse maps:get(id, Entry) =:= IdFilter of
            true -> {ok, [Entry | Acc]};
            false -> {ok, Acc}
        end
    end,
    case barrel_docdb:fold_history(DbBin, Fun, [], FoldOpts) of
        {ok, Entries} -> {ok, lists:reverse(Entries)};
        {error, _} = Err -> Err
    end.

%% @doc Every retained version of a document: the current winner (with
%% last-writer provenance when recorded) followed by live conflict
%% siblings and superseded versions.
-spec doc_versions(db(), binary()) -> {ok, [map()]} | {error, term()}.
doc_versions(#{docdb := DbBin}, DocId) ->
    barrel_docdb:get_doc_versions(DbBin, DocId).

%% @doc The body of one version of a document (current or archived;
%% swept bodies are gone).
-spec version_body(db(), binary(), binary()) ->
    {ok, map()} | {error, not_found}.
version_body(#{docdb := DbBin}, DocId, VersionToken) ->
    barrel_docdb:get_version_body(DbBin, DocId, VersionToken).

%% @doc version_body/3 with options: `include_embedding => true' adds the
%% vector of that version as `_embedding'.
-spec version_body(db(), binary(), binary(), map()) ->
    {ok, map()} | {error, not_found}.
version_body(#{docdb := DbBin}, DocId, VersionToken, Opts) ->
    barrel_docdb:get_version_body(DbBin, DocId, VersionToken, Opts).

%% @doc The oldest HLC the history is complete from (undefined until a
%% retention sweep runs).
-spec history_floor(db()) -> barrel_hlc:timestamp() | undefined.
history_floor(#{docdb := DbBin}) ->
    barrel_docdb:history_floor(DbBin).

%% @doc Subscribe to a changes stream from `Since'. Returns a stream pid.
-spec subscribe(db(), term()) -> {ok, pid()} | {error, term()}.
subscribe(#{docdb := DbBin}, Since) ->
    barrel_docdb:subscribe_changes(DbBin, Since).

%% @doc Subscribe to a changes stream with options.
-spec subscribe(db(), term(), map()) -> {ok, pid()} | {error, term()}.
subscribe(#{docdb := DbBin}, Since, Opts) ->
    barrel_docdb:subscribe_changes(DbBin, Since, Opts).

%% @doc Acknowledge a push-mode batch (drives backpressure).
-spec subscribe_ack(pid(), reference()) -> ok.
subscribe_ack(Stream, ReqId) ->
    barrel_changes_stream:ack(Stream, ReqId).

%% @doc Stop a changes stream started with subscribe/2,3.
-spec subscribe_stop(pid()) -> ok.
subscribe_stop(Stream) ->
    barrel_changes_stream:stop(Stream).

%% @doc Encode an HLC timestamp (the cursor returned by {@link changes/2}) as a
%% JSON/URL-safe string, for transports that serialise the changes feed.
-spec hlc_encode(term()) -> binary().
hlc_encode(Hlc) ->
    %% urlsafe: cursors travel in query strings, where '+' and '/'
    %% get mangled (12-byte HLCs never pad)
    base64:encode(barrel_hlc:encode(Hlc), #{mode => urlsafe}).

%% @doc Decode a cursor produced by {@link hlc_encode/1} back to an HLC
%% timestamp usable as the `Since' argument of {@link changes/2}.
-spec hlc_decode(binary()) -> term().
hlc_decode(Cursor) ->
    %% accept both alphabets: standard-base64 cursors predate the
    %% urlsafe encoding
    Bin = try base64:decode(Cursor, #{mode => urlsafe})
          catch error:_ -> base64:decode(Cursor)
          end,
    barrel_hlc:decode(Bin).

%%====================================================================
%% Vectors (barrel_vectordb)
%%====================================================================

%% @doc Add a document to the vector store (text embedded by the store).
-spec vector_add(db(), binary(), binary(), map()) -> term().
vector_add(#{embedding := _}, _Id, _Text, _Metadata) ->
    %% Record mode: the document is the only write path (use put_doc;
    %% explicit vectors via the `vector' put option).
    {error, record_mode};
vector_add(#{vstore := Store}, Id, Text, Metadata) ->
    barrel_vectordb:add(Store, Id, Text, Metadata);
vector_add(_DocsOnly, _Id, _Text, _Metadata) ->
    {error, no_vector_store}.

%% @doc Add a document to the vector store with an explicit vector.
-spec vector_add(db(), binary(), binary(), map(), [float()]) -> term().
vector_add(#{embedding := _}, _Id, _Text, _Metadata, _Vector) ->
    {error, record_mode};
vector_add(#{vstore := Store}, Id, Text, Metadata, Vector) ->
    barrel_vectordb:add(Store, Id, Text, Metadata, Vector);
vector_add(_DocsOnly, _Id, _Text, _Metadata, _Vector) ->
    {error, no_vector_store}.

%% @doc Add many documents to the vector store in one atomic batch.
%%
%% Each element is either `{Id, Text, Metadata}' (text embedded by the store) or
%% `{Id, Text, Metadata, Vector}' (explicit vector). All elements must be the
%% same shape; a mixed batch returns `{error, mixed_batch}'.
-spec vector_add_batch(db(), [tuple()]) ->
    {ok, map()} | {error, term()}.
vector_add_batch(#{embedding := _}, _Docs) ->
    {error, record_mode};
vector_add_batch(#{vstore := Store}, Docs) ->
    case batch_kind(Docs) of
        explicit -> barrel_vectordb:add_vector_batch(Store, Docs);
        auto -> barrel_vectordb:add_batch(Store, Docs);
        mixed -> {error, mixed_batch}
    end;
vector_add_batch(_DocsOnly, _Docs) ->
    {error, no_vector_store}.

%% @doc Get a stored vector entry by id.
-spec vector_get(db(), binary()) -> term().
vector_get(#{vstore := Store}, Id) ->
    barrel_vectordb:get(Store, Id);
vector_get(_DocsOnly, _Id) ->
    {error, no_vector_store}.

%% @doc Delete a vector entry by id.
-spec vector_delete(db(), binary()) -> term().
vector_delete(#{vstore := Store}, Id) ->
    barrel_vectordb:delete(Store, Id);
vector_delete(_DocsOnly, _Id) ->
    {error, no_vector_store}.

%% @doc Semantic search over the vector store.
-spec search(db(), binary(), map()) -> term().
search(#{embedding := _, embed := Embed, vstore := Store}, Query, Opts) ->
    %% Record mode: barrel owns embedding (the store has none)
    case embed_one(Query, Embed) of
        {ok, Vector} -> barrel_vectordb:search_vector(Store, Vector, Opts);
        {error, Reason} -> {error, {embed_failed, Reason}}
    end;
search(#{vstore := Store}, Query, Opts) ->
    barrel_vectordb:search(Store, Query, Opts);
search(_DocsOnly, _Query, _Opts) ->
    {error, no_vector_store}.

%% @doc Vector search with an explicit query vector.
-spec search_vector(db(), [float()], map()) -> term().
search_vector(#{vstore := Store}, Vector, Opts) ->
    barrel_vectordb:search_vector(Store, Vector, Opts);
search_vector(_DocsOnly, _Vector, _Opts) ->
    {error, no_vector_store}.

%% @doc BM25 keyword search.
-spec search_bm25(db(), binary(), map()) -> term().
search_bm25(#{vstore := Store}, Query, Opts) ->
    barrel_vectordb:search_bm25(Store, Query, Opts);
search_bm25(_DocsOnly, _Query, _Opts) ->
    {error, no_vector_store}.

%% @doc Hybrid (vector + BM25) search.
%% On record-mode databases barrel embeds the query itself and
%% passes it as `query_vector' (the store has no embedder).
-spec search_hybrid(db(), binary(), map()) -> term().
search_hybrid(#{embedding := _, embed := Embed, vstore := Store}, Query, Opts) ->
    case embed_one(Query, Embed) of
        {ok, Vector} ->
            barrel_vectordb:search_hybrid(Store, Query,
                                          Opts#{query_vector => Vector});
        {error, Reason} ->
            {error, {embed_failed, Reason}}
    end;
search_hybrid(#{vstore := Store}, Query, Opts) ->
    barrel_vectordb:search_hybrid(Store, Query, Opts);
search_hybrid(_DocsOnly, _Query, _Opts) ->
    {error, no_vector_store}.

%% @doc Embed a text with the database's own embedder: the one the
%% embedding policy configured on a record-mode database, the vector
%% store's on a plain one. Same model and dimension as the indexed
%% vectors, so the result can be passed to {@link search_vector/3}.
-spec embed(db(), binary()) -> {ok, [float()]} | {error, term()}.
embed(#{embedding := _, embed := Embed}, Text) ->
    embed_one(Text, Embed);
embed(#{vstore := Store}, Text) ->
    barrel_vectordb:embed(Store, Text);
embed(_DocsOnly, _Text) ->
    {error, no_vector_store}.

%% @doc Embed several texts in one provider call (see {@link embed/2}).
-spec embed_batch(db(), [binary()]) -> {ok, [[float()]]} | {error, term()}.
embed_batch(#{embedding := _, embed := Embed}, Texts) ->
    embed_many(Texts, Embed);
embed_batch(#{vstore := Store}, Texts) ->
    barrel_vectordb:embed_batch(Store, Texts);
embed_batch(_DocsOnly, _Texts) ->
    {error, no_vector_store}.

%% @doc Describe the database's embedder: `configured', `providers' and
%% `dimension' (see `barrel_embed:info/1'), plus its identity: provider,
%% model, revision, dimensions, distance, preprocessing and fingerprint
%% (see {@link barrel_embed_fingerprint}).
-spec embedder_info(db()) -> {ok, map()} | {error, no_vector_store}.
embedder_info(#{embedding := Policy, embed := Embed, vstore := Store,
                dimensions := Dim}) ->
    Info = barrel_embed:info(Embed),
    {_, Distance} = vector_space(Store),
    {ok, maps:merge(Info, barrel_embed_fingerprint:identity(Info, Dim,
                                                            Distance, Policy))};
embedder_info(#{vstore := Store}) ->
    {ok, Info} = barrel_vectordb:embedder_info(Store),
    {Dim, Distance} = vector_space(Store),
    {ok, maps:merge(Info, barrel_embed_fingerprint:identity(Info, Dim,
                                                            Distance, none))};
embedder_info(_DocsOnly) ->
    {error, no_vector_store}.

%% @doc The fingerprint `embedder_info/1' would report for a database
%% opened in record mode with `Policy', vectors of `Dim' dimensions and
%% `Distance', computed without starting the embedder. `undefined' when
%% the policy has no embedder or its model is unknown.
-spec embedding_fingerprint(map(), pos_integer(), atom() | binary()) ->
    {ok, binary() | undefined} | {error, term()}.
embedding_fingerprint(Policy0, Dim, Distance) ->
    case barrel_embedding_policy:validate(Policy0) of
        {ok, Policy} -> {ok, policy_fingerprint(Policy, Dim, Distance)};
        {error, _} = Err -> Err
    end.

policy_fingerprint(#{embedder := Embedder} = Policy, Dim, Distance) ->
    Info = barrel_embed:describe(Embedder, Dim),
    Ident = barrel_embed_fingerprint:identity(Info, Dim, Distance, Policy),
    maps:get(fingerprint, Ident, undefined);
policy_fingerprint(_Policy, _Dim, _Distance) ->
    undefined.

%% @doc Vector store statistics.
-spec vector_stats(db()) -> term().
vector_stats(#{vstore := Store}) ->
    barrel_vectordb:stats(Store);
vector_stats(_DocsOnly) ->
    {error, no_vector_store}.

%%====================================================================
%% Internal
%%====================================================================

%% @private Classify a vector batch: all 4-tuples (explicit vectors), all
%% 3-tuples (auto-embed), or mixed. An empty list embeds (a no-op batch).
-spec batch_kind([tuple()]) -> explicit | auto | mixed.
batch_kind([]) ->
    auto;
batch_kind(Docs) ->
    Sizes = lists:usort([tuple_size(D) || D <- Docs, is_tuple(D)]),
    case Sizes of
        [4] -> explicit;
        [3] -> auto;
        _ -> mixed
    end.

%% @private Open the docdb database, creating it if it does not exist.
-spec ensure_docdb(binary(), map()) -> {ok, pid()} | {error, term()}.
to_name(Name) when is_binary(Name) -> Name;
to_name(Name) when is_atom(Name) -> atom_to_binary(Name, utf8).

ensure_docdb(DbBin, DocOpts) ->
    case barrel_docdb:open_db(DbBin) of
        {ok, Pid} ->
            {ok, Pid};
        {error, _} ->
            barrel_docdb:create_db(DbBin, DocOpts)
    end.

%% Start the vector store either linked to the caller (default: the caller
%% owns the store's life) or under barrel_vectordb_store_sup (when the
%% caller must not be the store's parent, e.g. a barrel_dbs open worker).
%% Both leave the docdb server supervised as usual.
start_vstore(Config, true) -> barrel_vectordb:start_supervised(Config);
start_vstore(Config, false) -> barrel_vectordb:start_link(Config).

put_encryption(DocOpts, disabled) -> DocOpts;
put_encryption(DocOpts, Spec) -> DocOpts#{encryption => Spec}.

with_encryption(Map, disabled) -> Map;
with_encryption(Map, Spec) -> Map#{encryption => Spec}.

%% The vectordb side of a composed db encrypts under the SAME key as
%% its docdb: one logical database, one key. The key resolves on the
%% docdb KEYSPACE, so a branch's fresh vector store gets its parent's
%% key. Vectordb never calls the provider itself.
%% @private Where the vector store lives when the caller names no path:
%% next to the document store, under the same data directory, so the
%% data directory holds the whole database. A store already in the old
%% default (priv/barrel_vectordb_<name> under the working directory) is
%% kept where it is, with a notice.
with_vec_path(_DbBin, #{path := _} = VecConfig) -> VecConfig;
with_vec_path(_DbBin, #{db_path := _} = VecConfig) -> VecConfig;
with_vec_path(DbBin, VecConfig) ->
    Legacy = "priv/barrel_vectordb_" ++ binary_to_list(DbBin),
    case filelib:is_dir(Legacy) of
        true ->
            logger:notice("barrel: vector store of ~s stays in ~s; set "
                          "vectordb => #{db_path => ...} to move it under "
                          "the data directory", [DbBin, Legacy]),
            VecConfig#{db_path => Legacy};
        false ->
            {ok, #{db_path := DocPath}} = barrel_docdb:db_info(DbBin),
            VecConfig#{db_path => unicode:characters_to_list(DocPath) ++ ".vectordb"}
    end.

vec_crypto_config(_DbBin, disabled, VecConfig) ->
    {ok, VecConfig};
vec_crypto_config(DbBin, Spec, VecConfig) ->
    {ok, Info} = barrel_docdb:db_info(DbBin),
    Keyspace = maps:get(keyspace, Info, DbBin),
    case barrel_keyprovider:key_for_db(Spec, Keyspace) of
        {ok, plaintext} ->
            {ok, VecConfig};
        {ok, Key} ->
            {ok, VecConfig#{crypto => #{key => Key}}};
        {error, Reason} ->
            {error, {encryption_key_error, Reason}}
    end.

%%====================================================================
%% Internal: record mode
%%====================================================================

%% @private Tag record-mode writes for the embedding indexer; plain
%% databases pass options through untouched. User-supplied outbox tags
%% are preserved.
-spec record_write_opts(db(), map()) -> map().
record_write_opts(#{embedding := _}, Opts) ->
    Tags = maps:get(outbox, Opts, []),
    Opts#{outbox => lists:usort([?EMBED_TAG | Tags])};
record_write_opts(_Db, Opts) ->
    Opts.

%% @private Decide how a record-mode write indexes. Precedence:
%% `vector' put option, then the document's `<<"_embedding">>' field,
%% then the policy (sync embeds inline, async defers to the indexer).
%% Client-supplied vectors are dimension-checked BEFORE the write; an
%% async-mode `_embedding' stays async (it persists in the body, so the
%% indexer picks it up without embedding).
-spec sync_action(db(), map() | binary(), map()) ->
    async | {sync, [number()] | undefined} | {error, term()}.
sync_action(#{embedding := Policy, dimensions := Dim}, Doc, Opts) ->
    Supplied = case maps:get(vector, Opts, undefined) of
        Vector when is_list(Vector) -> Vector;
        undefined -> doc_embedding(Doc)
    end,
    case Supplied of
        undefined ->
            case barrel_embedding_policy:mode(Policy) of
                sync -> {sync, undefined};
                async -> async
            end;
        Vector2 when length(Vector2) =/= Dim ->
            {error, {dimension_mismatch, Dim, length(Vector2)}};
        Vector2 ->
            case {maps:is_key(vector, Opts),
                  barrel_embedding_policy:mode(Policy)} of
                {false, async} -> async;  %% _embedding persists; indexer uses it
                _ -> {sync, Vector2}
            end
    end;
sync_action(_Db, _Doc, _Opts) ->
    async.

%% @private A client-supplied embedding carried in the document, in
%% either accepted shape (bare vector, or object with client source;
%% computed objects are round-tripped derived data, not an override).
-spec doc_embedding(map() | binary()) -> [number()] | undefined.
doc_embedding(Doc) when is_map(Doc) ->
    case maps:get(<<"_embedding">>, Doc, undefined) of
        Vector when is_list(Vector) ->
            Vector;
        #{<<"vector">> := Vector} = Obj when is_list(Vector) ->
            case maps:get(<<"source">>, Obj, <<"client">>) of
                <<"computed">> -> undefined;
                _ -> Vector
            end;
        _ ->
            undefined
    end;
doc_embedding(_Binary) ->
    undefined.

%% @private Synchronous single put: embed (or validate the explicit
%% vector) BEFORE writing, write with the embed tag, index, ack. A
%% failure after the commit leaves the entry pending and nudges the
%% indexer, which heals it.
put_doc_sync(#{docdb := DbBin, embedding := Policy, embed := Embed,
               dimensions := Dim} = Db, Doc, Opts, ExplicitVector) ->
    DocMap = barrel_doc:to_map(Doc),
    Action = case ExplicitVector of
        undefined ->
            case barrel_embedding_policy:matches(Policy, DocMap) of
                true ->
                    Text = barrel_embedding_policy:text(Policy, DocMap),
                    case embed_one(Text, Embed) of
                        {ok, Vector} -> {index, Text, Vector};
                        {error, Reason} -> {error, {embed_failed, Reason}}
                    end;
                false ->
                    deindex
            end;
        Vector when length(Vector) =:= Dim ->
            {index, barrel_embedding_policy:text(Policy, DocMap), Vector};
        Vector ->
            {error, {dimension_mismatch, Dim, length(Vector)}}
    end,
    case Action of
        {error, _} = Err ->
            Err;
        _ ->
            %% Inject the vector into the doc so the embedding column
            %% commits atomically with the write (_embedding always
            %% holds the document's vector, whoever computed it).
            Doc2 = inject_embedding(DocMap, Action, ExplicitVector),
            WriteOpts = record_write_opts(Db, Opts#{return_hlc => true}),
            case barrel_docdb:put_doc(DbBin, Doc2, WriteOpts) of
                {ok, Result} ->
                    ok = sync_index(Db, maps:get(<<"id">>, Result), Action,
                                    maps:get(hlc, Result)),
                    {ok, maps:remove(hlc, Result)};
                {error, _} = Err ->
                    Err
            end
    end.

%% @private Carry the resolved vector in the doc for atomic column
%% storage: client-supplied vectors (opt or already-carried field) keep
%% client provenance, policy-computed ones are marked computed inside
%% the _embedding object.
inject_embedding(DocMap, {index, _Text, Vector}, ExplicitVector) ->
    case ExplicitVector of
        undefined ->
            case doc_embedding(DocMap) of
                undefined ->
                    %% Policy-computed, including the case where the doc
                    %% round-trips a stale computed object: overwrite it
                    %% with the fresh vector.
                    DocMap#{<<"_embedding">> => #{<<"vector">> => Vector,
                                                  <<"source">> => <<"computed">>}};
                _ClientVector ->
                    DocMap %% client-carried, already in the doc
            end;
        _ ->
            %% explicit vector option: a client-supplied vector
            DocMap#{<<"_embedding">> => Vector}
    end;
inject_embedding(DocMap, deindex, _ExplicitVector) ->
    DocMap.

%% @private Synchronous batch put: embed all matching docs in one batch
%% before writing (any embed failure fails the whole batch, nothing
%% written), then index and ack the successful writes.
put_docs_sync(#{docdb := DbBin, embedding := Policy, embed := Embed} = Db,
              Docs, Opts) ->
    DocMaps = [barrel_doc:to_map(D) || D <- Docs],
    Plans = [plan_for(Policy, M) || M <- DocMaps],
    Texts = [Text || {embed, Text} <- Plans],
    case embed_many(Texts, Embed) of
        {ok, Vectors} ->
            {Docs2, Actions} = inject_batch(DocMaps, Plans, Vectors),
            WriteOpts = record_write_opts(Db, Opts#{return_hlc => true}),
            Results = barrel_docdb:put_docs(DbBin, Docs2, WriteOpts),
            ok = sync_index_batch(Db, lists:zip(Results, Actions)),
            [case R of
                 {ok, Result} -> {ok, maps:remove(hlc, Result)};
                 Other -> Other
             end || R <- Results];
        {error, Reason} ->
            {error, {embed_failed, Reason}}
    end.

%% @private Index plan for one document: a carried _embedding wins, then
%% the policy fields, else the vector is removed.
plan_for(Policy, DocMap) ->
    case doc_embedding(DocMap) of
        undefined ->
            case barrel_embedding_policy:matches(Policy, DocMap) of
                true -> {embed, barrel_embedding_policy:text(Policy, DocMap)};
                false -> deindex
            end;
        Vector ->
            %% dimension validated before the write (validate_batch_embeddings)
            {index, barrel_embedding_policy:text(Policy, DocMap), Vector}
    end.

%% @private Pair each embed plan with its vector and inject computed
%% vectors into their docs (atomic column storage); carried vectors are
%% already in the doc.
inject_batch(DocMaps, Plans, Vectors) ->
    inject_batch(DocMaps, Plans, Vectors, [], []).

inject_batch([], [], [], DocAcc, ActAcc) ->
    {lists:reverse(DocAcc), lists:reverse(ActAcc)};
inject_batch([DocMap | DocMaps], [{embed, Text} | Plans], [Vector | Vectors],
             DocAcc, ActAcc) ->
    Doc2 = DocMap#{<<"_embedding">> => #{<<"vector">> => Vector,
                                         <<"source">> => <<"computed">>}},
    inject_batch(DocMaps, Plans, Vectors,
                 [Doc2 | DocAcc], [{index, Text, Vector} | ActAcc]);
inject_batch([DocMap | DocMaps], [{index, _, _} = Given | Plans], Vectors,
             DocAcc, ActAcc) ->
    inject_batch(DocMaps, Plans, Vectors, [DocMap | DocAcc], [Given | ActAcc]);
inject_batch([DocMap | DocMaps], [deindex | Plans], Vectors, DocAcc, ActAcc) ->
    inject_batch(DocMaps, Plans, Vectors, [DocMap | DocAcc], [deindex | ActAcc]).

%% @private Which pipeline batch writes use on a record database.
batch_mode(#{embedding := Policy}) ->
    barrel_embedding_policy:mode(Policy);
batch_mode(_Db) ->
    async.

%% @private Fail a batch BEFORE writing when any document carries an
%% _embedding of the wrong dimension. Plain databases skip the scan.
-spec validate_batch_embeddings(db(), [map() | binary()]) -> ok | {error, term()}.
validate_batch_embeddings(#{embedding := _, dimensions := Dim}, Docs) ->
    Bad = lists:filtermap(
        fun(Doc) ->
            case doc_embedding(Doc) of
                undefined -> false;
                Vector when length(Vector) =:= Dim -> false;
                Vector -> {true, length(Vector)}
            end
        end,
        Docs),
    case Bad of
        [] -> ok;
        [Len | _] -> {error, {dimension_mismatch, Dim, Len}}
    end;
validate_batch_embeddings(_Db, _Docs) ->
    ok.

%% @private Apply one index action and ack its outbox entry. On a
%% vectordb failure the entry stays pending; the nudged indexer heals.
-spec sync_index(db(), binary(), {index, binary(), [float()]} | deindex,
                 term()) -> ok.
sync_index(#{docdb := DbBin, vstore := VStore} = Db, Id, Action, Hlc) ->
    Applied = case Action of
        {index, Text, Vector} ->
            try barrel_vectordb:add_index_only(VStore, Id, Text, Vector)
            catch Class:Reason -> {error, {Class, Reason}}
            end;
        deindex ->
            try barrel_vectordb:delete(VStore, Id)
            catch Class:Reason -> {error, {Class, Reason}}
            end
    end,
    case Applied of
        ok ->
            _ = barrel_docdb:outbox_ack(DbBin, ?EMBED_TAG, [Hlc]),
            ok;
        {error, not_found} ->
            _ = barrel_docdb:outbox_ack(DbBin, ?EMBED_TAG, [Hlc]),
            ok;
        {error, _} ->
            nudge_indexer(Db, ok)
    end.

%% @private Batch variant: index the successful writes, ack them; failed
%% writes (conflicts) have no outbox entry to handle.
sync_index_batch(_Db, []) ->
    ok;
sync_index_batch(Db, [{Result, Action} | Rest]) ->
    _ = case Result of
        {ok, Ok} ->
            sync_index(Db, maps:get(<<"id">>, Ok), Action, maps:get(hlc, Ok));
        {error, _} ->
            ok
    end,
    sync_index_batch(Db, Rest).

%% @private Embed helpers with crash isolation.
embed_one(Text, Embed) ->
    try barrel_embed:embed(Text, Embed)
    catch Class:Reason -> {error, {Class, Reason}}
    end.

embed_many([], _Embed) ->
    {ok, []};
embed_many(Texts, Embed) ->
    try barrel_embed:embed_batch(Texts, Embed)
    catch Class:Reason -> {error, {Class, Reason}}
    end.

%% @private Wake the record indexer after a successful record-mode
%% write. The indexer may be restarting; that is fine, it polls as a
%% fallback.
-spec nudge_indexer(db(), term()) -> ok.
nudge_indexer(#{name := Name, embedding := _}, Result) ->
    case Result of
        {error, _} -> ok;
        _ -> barrel_record_indexer:nudge(Name)
    end;
nudge_indexer(_Db, _Result) ->
    ok.

%% @private Start the per-database indexer under barrel_record_sup.
%% Record mode needs the barrel application running (the supervisor).
-spec start_indexer(binary(), barrel_embedding_policy:policy(), term(),
                    pos_integer()) -> ok | {error, term()}.
start_indexer(DbBin, Policy, EmbedState, Dim) ->
    case erlang:whereis(barrel_record_sup) of
        undefined ->
            {error, barrel_app_not_started};
        _Pid ->
            case barrel_record_sup:start_indexer(#{
                     name => DbBin, db => DbBin, vstore => DbBin,
                     policy => Policy, embed => EmbedState,
                     dimensions => Dim}) of
                {ok, _} -> ok;
                {error, {already_started, _}} -> ok;
                {error, _} = Err -> Err
            end
    end.

%% @private Resolve the vector dimension from policy and vectordb config
%% (they must agree when both are set).
-spec resolve_dimension(barrel_embedding_policy:policy(), map()) ->
    {ok, pos_integer()} | {error, term()}.
resolve_dimension(Policy, VecConfig) ->
    PDim = maps:get(dimensions, Policy, undefined),
    VDim = case maps:get(dimension, VecConfig, undefined) of
        undefined -> maps:get(dimensions, VecConfig, undefined);
        D -> D
    end,
    case {PDim, VDim} of
        {undefined, undefined} -> {ok, 768};
        {undefined, D2} -> {ok, D2};
        {D2, undefined} -> {ok, D2};
        {Same, Same} -> {ok, Same};
        {P, V} -> {error, {dimension_mismatch, P, V}}
    end.

%% @private Initialise barrel's embedder from the policy. A policy
%% without an embedder still yields a state; embedding then fails at
%% write time and is handled by the indexer (or an explicit vector).
-spec init_embed(barrel_embedding_policy:policy(), pos_integer()) ->
    {ok, term()} | {error, term()}.
init_embed(Policy, Dim) ->
    Cfg0 = case maps:get(embedder, Policy, undefined) of
        undefined -> #{};
        Embedder -> #{embedder => Embedder}
    end,
    barrel_embed:init(Cfg0#{dimensions => Dim}).

%% A read-only database keeps the policy it was opened with in memory.
maybe_persist_policy(#{read_only := true}, _DbBin, _Policy) -> ok;
maybe_persist_policy(_Opts, DbBin, Policy) -> persist_policy(DbBin, Policy).

%% Read-only record mode runs no indexer: nothing is written. BM25 needs
%% no refill: the vector store rebuilds a memory index from the documents
%% at open and a disk index is durable.
record_side(#{read_only := true}, _DbBin, _Policy, _Embed, _Dim) ->
    ok;
record_side(_Opts, DbBin, Policy, Embed, Dim) ->
    start_indexer(DbBin, Policy, Embed, Dim).

with_read_only(#{read_only := true}, Db) -> Db#{read_only => true};
with_read_only(_Opts, Db) -> Db.

%% @private Persist the policy as a local doc. On reopen with a changed
%% policy, warn and overwrite: existing documents are NOT reindexed.
-spec persist_policy(binary(), barrel_embedding_policy:policy()) -> ok.
persist_policy(DbBin, Policy) ->
    New = term_to_binary(Policy),
    case barrel_docdb:get_local_doc(DbBin, ?POLICY_DOC) of
        {ok, #{<<"policy">> := Old}} when Old =/= New ->
            logger:warning(
                "barrel: embedding policy changed for ~s; existing documents "
                "are not reindexed", [DbBin]),
            ok = barrel_docdb:put_local_doc(
                DbBin, ?POLICY_DOC, #{<<"policy">> => New});
        {ok, _Unchanged} ->
            ok;
        {error, not_found} ->
            ok = barrel_docdb:put_local_doc(
                DbBin, ?POLICY_DOC, #{<<"policy">> => New})
    end.
