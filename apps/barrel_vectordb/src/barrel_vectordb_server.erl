%%%-------------------------------------------------------------------
%%% @doc Per-store gen_server managing RocksDB, vector index, and embeddings
%%%
%%% Each store runs as a separate gen_server registered under its name.
%%% Handles all document operations, search, and embedding coordination.
%%%
%%% Calls are served in arrival order. A write call (add, add_vector,
%%% add_batch, add_vector_batch, index_only, index_only_batch) also pulls
%%% the other calls already queued, up to `max_batch_size' writes: those
%%% writes join its single atomic RocksDB WriteBatch, reads in between are
%%% answered on the spot. Concurrent writers therefore coalesce into one
%%% commit, without touching casts, infos, or system messages.
%%%
%%% Supports pluggable vector index backends:
%%% - hnsw: Pure Erlang HNSW implementation (default)
%%% - faiss: Facebook FAISS via NIF binding (optional, requires barrel_faiss)
%%%
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_vectordb_server).
-behaviour(gen_server).

-include("barrel_vectordb.hrl").

%% Long timeout for operations that may take a while (1 hour in ms)
-define(LONG_TIMEOUT, 3600000).

%% Upper bound on queued writes merged into one RocksDB batch.
-define(DEFAULT_MAX_BATCH, 256).

%% Documents fetched per docstore read while rebuilding BM25 at open.
-define(BM25_REBUILD_CHUNK, 256).

%% API
-export([
    start_link/2,
    stop/1,
    get_db_path/1,
    add/4,
    add_vector/5,
    add_batch/2,
    add_vector_batch/2,
    add_index_only/4,
    add_index_only_batch/2,
    get/2,
    update/4,
    upsert/4,
    delete/2,
    peek/2,
    search/3,
    search_vector/3,
    search_bm25/3,
    search_hybrid/3,
    embed/2,
    embed_batch/2,
    stats/1,
    count/1,
    embedder_info/1,
    checkpoint/1,
    persist_index/1,
    backup/2,
    bm25_info/1,
    bm25_compact/1
]).

%% gen_server callbacks
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2, code_change/3]).

-type store_ref() :: atom() | binary() | pid().

%% Reserved hnsw_graph CF keys (doc ids never start with "__hnsw_").
-define(HNSW_SEQ_KEY, <<"__hnsw_seq__">>).
-define(HNSW_GRAPH_HEADER_KEY, <<"__hnsw_graph__">>).
-define(HNSW_GRAPH_CHUNK_PREFIX, <<"__hnsw_graph__:">>).
-define(GRAPH_CHUNK_SIZE, 8388608).

-record(state, {
    name :: binary(),
    max_batch :: pos_integer(),
    db :: rocksdb:db_handle(),
    cf_vectors :: rocksdb:cf_handle(),
    cf_metadata :: rocksdb:cf_handle(),
    cf_text :: rocksdb:cf_handle(),
    cf_hnsw :: rocksdb:cf_handle(),
    index :: term(),                      %% Vector index (HNSW or FAISS state)
    index_module :: module(),             %% Index backend module
    dimension :: pos_integer(),
    embed_state :: map(),
    config :: map(),
    %% BM25 support
    bm25_index :: term() | undefined,     %% BM25 index state
    bm25_backend :: memory | disk | none, %% BM25 backend type
    %% Document backend for text + metadata. `undefined' = this store's own
    %% RocksDB column families (default). `{Module, Ctx}' = an external
    %% barrel_vectordb_docstore (vectors always stay local).
    docstore :: undefined | {module(), term()},
    %% Encryption context: none, or the key + EncryptedEnv shared by
    %% this store's RocksDBs and disk indexes. Retained here because
    %% the NIF frees the env when the handle is garbage collected.
    crypto = none :: barrel_vectordb_crypto:ctx(),
    %% Graph persistence: seq is bumped inside every index-mutating
    %% RocksDB batch; the persisted graph records the seq it reflects,
    %% so load only trusts an exact match. graph_dirty marks an in-RAM
    %% index that may diverge from committed data (persist refuses).
    index_seq = 0 :: non_neg_integer(),
    graph_dirty = false :: boolean(),
    index_origin = new :: new | loaded | rebuilt,
    %% Narrow-filter scans run in their own processes so the store keeps
    %% answering: at most max_scans at once (monitor ref => {Pid, Job});
    %% the others wait in order, each with the snapshot of the moment its
    %% search was handled.
    scans = #{} :: #{reference() => {pid(), map()}},
    scan_queue = queue:new() :: queue:queue(map()),
    max_scans = 1 :: pos_integer(),
    %% read options of a scan process (its snapshot); [] in the store
    read_opts = [] :: list()
}).

%%====================================================================
%% API
%%====================================================================

%% @doc Start a named store.
%% Config options:
%%   - db_path: RocksDB storage path
%%   - dimension: Vector dimension
%%   - hnsw: HNSW index configuration
%%   - batch: #{max_batch_size => N}, queued writes merged into one RocksDB
%%     batch (default 256); min_batch_size is accepted and ignored
-spec start_link(atom() | binary(), map()) -> {ok, pid()} | {error, term()}.
start_link(Name, Config) ->
    %% Names are binaries internally: stores register in
    %% barrel_vectordb_registry instead of {local, Atom}, so
    %% dynamically named ephemeral stores never grow the atom table.
    ok = barrel_vectordb_registry:ensure(),
    NameBin = to_name(Name),
    gen_server:start_link(
        {via, barrel_vectordb_registry, {vstore, NameBin}}, ?MODULE,
        {NameBin, Config}, []).

%% Resolve a caller-supplied store reference to something gen_server
%% accepts: pids pass through, names (atom or binary) go through the
%% registry.
ref(Pid) when is_pid(Pid) -> Pid;
ref(Name) ->
    {via, barrel_vectordb_registry, {vstore, to_name(Name)}}.

to_name(Name) when is_binary(Name) -> Name;
to_name(Name) when is_atom(Name) -> atom_to_binary(Name, utf8).

%% @doc Stop a store.
-spec stop(store_ref()) -> ok.
stop(Store) ->
    gen_server:stop(ref(Store)).

%% @doc The store's storage path (RocksDB dir; bm25/diskann nest
%% under it).
-spec get_db_path(store_ref()) -> {ok, string()}.
get_db_path(Store) ->
    gen_server:call(ref(Store), get_db_path).

%% @doc Add document with auto-embedding.
-spec add(store_ref(), binary(), binary(), map()) -> ok | {error, term()}.
add(Store, Id, Text, Metadata) ->
    gen_server:call(ref(Store), {add, Id, Text, Metadata}, ?LONG_TIMEOUT).

%% @doc Add document with explicit vector.
-spec add_vector(store_ref(), binary(), binary(), map(), [float()]) -> ok | {error, term()}.
add_vector(Store, Id, Text, Metadata, Vector) ->
    gen_server:call(ref(Store), {add_vector, Id, Text, Metadata, Vector}, ?LONG_TIMEOUT).

%% @doc Add multiple documents.
-spec add_batch(store_ref(), [{binary(), binary(), map()}]) ->
    {ok, #{inserted := non_neg_integer()}} | {error, term()}.
add_batch(Store, Docs) ->
    gen_server:call(ref(Store), {add_batch, Docs}, ?LONG_TIMEOUT).

%% @doc Add multiple documents with pre-computed vectors (bulk insert).
-spec add_vector_batch(store_ref(), [{binary(), binary(), map(), [float()]}]) ->
    {ok, #{inserted := non_neg_integer()}} | {error, term()}.
add_vector_batch(Store, Docs) ->
    gen_server:call(ref(Store), {add_vector_batch, Docs}, ?LONG_TIMEOUT).

%% @doc Index a vector without storing text/metadata (see barrel_vectordb).
-spec add_index_only(store_ref(), binary(), binary(), [float()]) ->
    ok | {error, term()}.
add_index_only(Store, Id, Text, Vector) ->
    gen_server:call(ref(Store), {index_only, Id, Text, Vector}, ?LONG_TIMEOUT).

%% @doc Index multiple vectors without storing text/metadata.
-spec add_index_only_batch(store_ref(), [{binary(), binary(), [float()]}]) ->
    {ok, #{inserted := non_neg_integer()}} | {error, term()}.
add_index_only_batch(Store, Entries) ->
    gen_server:call(ref(Store), {index_only_batch, Entries}, ?LONG_TIMEOUT).

%% @doc Get document by ID.
-spec get(store_ref(), binary()) -> {ok, map()} | not_found | {error, term()}.
get(Store, Id) ->
    gen_server:call(ref(Store), {get, Id}).

%% @doc Update document metadata (re-embeds the text).
-spec update(store_ref(), binary(), binary(), map()) -> ok | not_found | {error, term()}.
update(Store, Id, Text, Metadata) ->
    gen_server:call(ref(Store), {update, Id, Text, Metadata}, ?LONG_TIMEOUT).

%% @doc Insert or update document.
-spec upsert(store_ref(), binary(), binary(), map()) -> ok | {error, term()}.
upsert(Store, Id, Text, Metadata) ->
    gen_server:call(ref(Store), {upsert, Id, Text, Metadata}, ?LONG_TIMEOUT).

%% @doc Delete document.
-spec delete(store_ref(), binary()) -> ok | {error, term()}.
delete(Store, Id) ->
    gen_server:call(ref(Store), {delete, Id}).

%% @doc Peek at documents (sample without search).
-spec peek(store_ref(), pos_integer()) -> {ok, [map()]}.
peek(Store, Limit) ->
    gen_server:call(ref(Store), {peek, Limit}).

%% @doc Search with text query.
-spec search(store_ref(), binary(), map()) -> {ok, [map()]} | {error, term()}.
search(Store, Query, Opts) ->
    gen_server:call(ref(Store), {search, Query, Opts}, ?LONG_TIMEOUT).

%% @doc Search with vector query.
-spec search_vector(store_ref(), [float()], map()) -> {ok, [map()]} | {error, term()}.
search_vector(Store, Vector, Opts) ->
    gen_server:call(ref(Store), {search_vector, Vector, Opts}, ?LONG_TIMEOUT).

%% @doc Search with BM25 text query.
%% Opts: #{k => integer()}
-spec search_bm25(store_ref(), binary(), map()) -> {ok, [{binary(), float()}]} | {error, term()}.
search_bm25(Store, Query, Opts) ->
    gen_server:call(ref(Store), {search_bm25, Query, Opts}, ?LONG_TIMEOUT).

%% @doc Hybrid search combining BM25 and vector search.
%% Opts: #{k => integer(), bm25_weight => float(), vector_weight => float(), fusion => rrf | linear}
-spec search_hybrid(store_ref(), binary(), map()) -> {ok, [map()]} | {error, term()}.
search_hybrid(Store, Query, Opts) ->
    gen_server:call(ref(Store), {search_hybrid, Query, Opts}, ?LONG_TIMEOUT).

%% @doc Get BM25 index information.
-spec bm25_info(store_ref()) -> {ok, map()} | {error, bm25_not_enabled}.
bm25_info(Store) ->
    gen_server:call(ref(Store), bm25_info).

%% @doc Trigger BM25 index compaction (disk backend only).
-spec bm25_compact(store_ref()) -> ok | {error, term()}.
bm25_compact(Store) ->
    gen_server:call(ref(Store), bm25_compact, ?LONG_TIMEOUT).

%% @doc Embed single text.
-spec embed(store_ref(), binary()) -> {ok, [float()]} | {error, term()}.
embed(Store, Text) ->
    gen_server:call(ref(Store), {embed, Text}, ?LONG_TIMEOUT).

%% @doc Embed multiple texts.
-spec embed_batch(store_ref(), [binary()]) -> {ok, [[float()]]} | {error, term()}.
embed_batch(Store, Texts) ->
    gen_server:call(ref(Store), {embed_batch, Texts}, ?LONG_TIMEOUT).

%% @doc Get store statistics.
-spec stats(store_ref()) -> {ok, map()}.
stats(Store) ->
    gen_server:call(ref(Store), stats).

%% @doc Get document count.
-spec count(store_ref()) -> non_neg_integer().
count(Store) ->
    gen_server:call(ref(Store), count).

%% @doc Get embedder information.
-spec embedder_info(store_ref()) -> {ok, map()}.
embedder_info(Store) ->
    gen_server:call(ref(Store), embedder_info).

%% @doc Checkpoint HNSW index to disk.
-spec checkpoint(store_ref()) -> ok.
checkpoint(Store) ->
    gen_server:call(ref(Store), checkpoint).

%% @doc Snapshot the store into Dir, which must not exist, while it keeps
%% serving: writes wait for the copy. See barrel_vectordb_backup.
-spec backup(store_ref(), file:filename_all()) -> ok | {error, term()}.
backup(Store, Dir) ->
    gen_server:call(ref(Store), {backup, unicode:characters_to_list(Dir)},
                    ?LONG_TIMEOUT).

%% @doc Persist the index graph to RocksDB now (also done at close and
%% checkpoint); the next open loads it instead of rebuilding.
-spec persist_index(store_ref()) -> ok | {error, term()}.
persist_index(Store) ->
    gen_server:call(ref(Store), persist_index, ?LONG_TIMEOUT).

%%====================================================================
%% gen_server callbacks
%%====================================================================

init({Name, Config}) ->
    process_flag(trap_exit, true),

    DbPath = maps:get(db_path, Config, "priv/barrel_vectordb_data"),
    Dimension = maps:get(dimension, Config, ?DEFAULT_DIMENSION),

    %% Document backend: undefined (own RocksDB CFs) by default, or an external
    %% barrel_vectordb_docstore. Raises on misconfiguration so the start fails.
    Docstore = init_docstore(Name, Config),

    %% Select index backend (default: hnsw)
    Backend = maps:get(backend, Config, hnsw),
    IndexModule = barrel_vectordb_index:backend_module(Backend),

    %% Get backend-specific configuration
    IndexConfig = case Backend of
        hnsw -> maps:get(hnsw, Config, #{});
        faiss -> maps:get(faiss, Config, #{});
        diskann ->
            DiskAnnConfig = maps:get(diskann, Config, #{}),
            %% Set default base_path relative to db_path if not specified
            case maps:is_key(base_path, DiskAnnConfig) of
                true -> DiskAnnConfig;
                false -> DiskAnnConfig#{base_path => filename:join(DbPath, "diskann")}
            end
    end,

    %% Initialize embedder
    EmbedConfig = Config#{dimensions => Dimension},
    case barrel_embed:init(EmbedConfig) of
        {ok, EmbedState} ->
            case init_crypto(Config, DbPath) of
                {ok, Crypto} ->
                    init_stores(Name, Config, DbPath, Dimension, Docstore,
                                IndexModule, IndexConfig, EmbedState, Crypto);
                {error, CryptoReason} ->
                    %% {error, _} (not {stop, _}): gen_server (OTP 26+) exits
                    %% normal on it, so a linked caller survives the
                    %% failed open and gets {error, CryptoReason}
                    {error, CryptoReason}
            end;
        {error, EmbedError} ->
            {stop, {embed_init_failed, EmbedError}}
    end.

init_stores(Name, Config, DbPath, Dimension, Docstore, IndexModule,
            IndexConfig, EmbedState, Crypto) ->
    Env = case Crypto of
        none -> undefined;
        #{env := E} -> E
    end,
    case init_rocksdb(DbPath, Env, read_only(Config)) of
        {ok, Db, CfHandles} ->
            IndexConfig1 = diskann_config(IndexModule, IndexConfig, Crypto,
                                          read_only(Config)),
            %% Load or create vector index
            case load_or_create_index(Db, CfHandles, Dimension, IndexConfig1, IndexModule) of
                {ok, Index, Origin} ->
                    %% Initialize BM25 index if configured
                    BM25Backend = maps:get(bm25_backend, Config, none),
                    case init_bm25(DbPath, BM25Backend, Config, Crypto) of
                        {ok, BM25Index} ->
                            State = #state{
                                name = Name,
                                max_batch = max_batch(Config),
                                max_scans = max_scans(Config),
                                db = Db,
                                cf_vectors = maps:get(vectors, CfHandles),
                                cf_metadata = maps:get(metadata, CfHandles),
                                cf_text = maps:get(text, CfHandles),
                                cf_hnsw = maps:get(hnsw, CfHandles),
                                index = Index,
                                index_module = IndexModule,
                                dimension = Dimension,
                                embed_state = EmbedState,
                                config = Config,
                                bm25_index = BM25Index,
                                bm25_backend = BM25Backend,
                                docstore = Docstore,
                                crypto = Crypto,
                                index_seq = read_index_seq(
                                    Db, maps:get(hnsw, CfHandles)),
                                index_origin = Origin
                            },
                            open_bm25(State);
                        {error, BM25Error} ->
                            {stop, {bm25_init_failed, BM25Error}}
                    end;
                {error, IndexError} ->
                    {stop, {index_init_failed, IndexError}}
            end;
        {error, Reason} ->
            {stop, {db_open_failed, Reason}}
    end.

%% Encryption: barrel resolves one key per logical database and
%% passes it as crypto => #{key => <<_:256>>}. The disk BM25 backend
%% and DiskANN encrypt their flat files with the same key.
init_crypto(Config, DbPath) ->
    barrel_vectordb_crypto:init(maps:get(crypto, Config, none), DbPath,
                                read_only(Config)).

read_only(Config) -> maps:get(read_only, Config, false) =:= true.

%% DiskANN owns flat files + an ids RocksDB: it gets the crypto context
%% (key + env) and the read-only flag alongside its config.
diskann_config(barrel_vectordb_diskann, IndexConfig, none, ReadOnly) ->
    IndexConfig#{read_only => ReadOnly};
diskann_config(barrel_vectordb_diskann, IndexConfig, Crypto, ReadOnly) ->
    IndexConfig#{crypto => Crypto, read_only => ReadOnly};
diskann_config(_IndexModule, IndexConfig, _Crypto, _ReadOnly) ->
    IndexConfig.

max_batch(Config) ->
    maps:get(max_batch_size, maps:get(batch, Config, #{}), ?DEFAULT_MAX_BATCH).

max_scans(Config) ->
    maps:get(max_scans, Config, max(1, erlang:system_info(schedulers) div 2)).

%% The write requests; everything else is served one by one.
write_op({add, _, _, _}) -> true;
write_op({add_vector, _, _, _, _}) -> true;
write_op({add_batch, _}) -> true;
write_op({add_vector_batch, _}) -> true;
write_op({index_only, _, _, _}) -> true;
write_op({index_only_batch, _}) -> true;
write_op(_) -> false.

%% Requests a read-only store refuses (read_only => true in the config).
ro_refused(Req) -> write_op(Req) orelse mutating_read(Req).

mutating_read({delete, _}) -> true;
mutating_read({update, _, _, _}) -> true;
mutating_read({upsert, _, _, _}) -> true;
mutating_read(bm25_compact) -> true;
mutating_read(persist_index) -> true;
mutating_read(_) -> false.

handle_call(Req, From, #state{config = #{read_only := true}} = State) ->
    case {ro_refused(Req), Req} of
        {true, _} -> {reply, {error, read_only}, State};
        {false, checkpoint} -> {reply, ok, State};
        {false, _} -> handle_call_rw(Req, From, State)
    end;
handle_call(Req, From, State) ->
    handle_call_rw(Req, From, State).

handle_call_rw(Req, From, State) ->
    case write_op(Req) of
        true ->
            handle_write(Req, From, State);
        false ->
            case handle_read(Req, State) of
                {scan, Job, State1} -> {noreply, start_scan(Job, From, State1)};
                {Reply, State1} -> {reply, Reply, State1}
            end
    end.

%% One RocksDB batch for this write and the writes already queued.
handle_write(Req, From, #state{max_batch = Max} = State) ->
    {Ops, State1} = drain_calls(Max - 1, [{call, From, Req}], State),
    {Replies, State2} = process_writes_atomic(Ops, State1),
    lists:foreach(fun({reply, F, R}) -> gen_server:reply(F, R) end, Replies),
    {noreply, State2}.

%% Take the calls already queued, in order: writes join the batch (up to
%% max_batch_size), reads are answered now, so call order is preserved.
drain_calls(0, Acc, State) ->
    {lists:reverse(Acc), State};
drain_calls(N, Acc, State) ->
    receive
        {'$gen_call', From, Req} ->
            case write_op(Req) of
                true ->
                    drain_calls(N - 1, [{call, From, Req} | Acc], State);
                false ->
                    case handle_read(Req, State) of
                        {scan, Job, State1} ->
                            drain_calls(N, Acc, start_scan(Job, From, State1));
                        {Reply, State1} ->
                            gen_server:reply(From, Reply),
                            drain_calls(N, Acc, State1)
                    end
            end
    after 0 ->
        {lists:reverse(Acc), State}
    end.

%% Serve one non-write request: {Reply, NewState}.
handle_read({get, Id}, State) ->
    Result = do_get(Id, State),
    {Result, State};

handle_read({delete, Id}, State) ->
    case do_delete(Id, State) of
        {ok, NewState} ->
            {ok, NewState};
        {error, Reason, NewState} ->
            {{error, Reason}, NewState}
    end;

handle_read({update, Id, Text, Metadata}, State) ->
    case do_get(Id, State) of
        {ok, _Existing} ->
            replace_entry(Id, Text, Metadata, State);
        not_found ->
            {not_found, State};
        {error, _} = Error ->
            {Error, State}
    end;

handle_read({upsert, Id, Text, Metadata}, State) ->
    case do_get(Id, State) of
        {ok, _Existing} ->
            replace_entry(Id, Text, Metadata, State);
        not_found ->
            case do_embed(Text, State) of
                {ok, Vector} ->
                    case do_add(Id, Text, Metadata, Vector, State) of
                        {ok, NewState} ->
                            {ok, NewState};
                        {error, Reason, NewState} ->
                            {{error, Reason}, NewState}
                    end;
                {error, _} = Error ->
                    {Error, State}
            end;
        {error, _} = Error ->
            {Error, State}
    end;

handle_read({peek, Limit}, State) ->
    Result = do_peek(Limit, State),
    {Result, State};

handle_read({search, Query, Opts}, State) ->
    case do_embed(Query, State) of
        {ok, Vector} ->
            read_result(do_search(Vector, Opts, State), State);
        {error, _} = Error ->
            {Error, State}
    end;

handle_read({search_vector, Vector, Opts}, #state{dimension = Dim} = State) ->
    case length(Vector) of
        Dim ->
            read_result(do_search(Vector, Opts, State), State);
        Other ->
            {{error, {dimension_mismatch, Dim, Other}}, State}
    end;

handle_read({embed, Text}, State) ->
    Result = do_embed(Text, State),
    {Result, State};

handle_read({embed_batch, Texts}, State) ->
    Result = do_embed_batch(Texts, State),
    {Result, State};

handle_read(stats, #state{index = Index, index_module = Mod,
                                                dimension = Dim, config = Config} = State) ->
    Stats = #{
        dimension => Dim,
        count => Mod:size(Index),
        index => Mod:info(Index),
        index_origin => State#state.index_origin,
        config => Config,
        scans => #{running => map_size(State#state.scans),
                   queued => queue:len(State#state.scan_queue)}
    },
    {{ok, Stats}, State};

handle_read(count, #state{index = Index, index_module = Mod} = State) ->
    {Mod:size(Index), State};

handle_read(embedder_info, #state{embed_state = EmbedState} = State) ->
    Info = barrel_embed:info(EmbedState),
    {{ok, Info}, State};

handle_read(checkpoint, #state{db = Db, cf_hnsw = CfHnsw,
                                                    index = Index, index_module = Mod} = State) ->
    _ = persist_index_meta(Db, CfHnsw, Index, Mod),
    _ = persist_index_graph(State),
    {ok, State};

handle_read(persist_index, State) ->
    {persist_index_graph(State), State};

%% The graph goes into the RocksDB first, so the copy opens without a
%% rebuild; a read-only store has nothing newer to write.
handle_read({backup, Dir}, #state{db = Db, cf_hnsw = CfHnsw, index = Index,
                                   index_module = Mod, config = Config} = State) ->
    _ = case read_only(Config) of
        true -> ok;
        false ->
            _ = persist_index_meta(Db, CfHnsw, Index, Mod),
            persist_index_graph(State)
    end,
    DbPath = maps:get(db_path, Config, "priv/barrel_vectordb_data"),
    {barrel_vectordb_backup:run(Dir, Db, #{db_path => DbPath,
                                           indexes => backup_indexes(State)}),
     State};

%% BM25 search
handle_read({search_bm25, Query, Opts}, State) ->
    Result = do_search_bm25(State, Query, Opts),
    {Result, State};

%% Hybrid search (BM25 + vector). A caller-supplied query_vector skips
%% the internal embedder, so embedder-less stores (callers embedding
%% queries themselves) can run hybrid search.
handle_read({search_hybrid, Query, Opts}, State) ->
    Embedded = case maps:get(query_vector, Opts, undefined) of
        undefined -> do_embed(Query, State);
        QueryVector when is_list(QueryVector) -> {ok, QueryVector}
    end,
    case Embedded of
        {ok, Vector} ->
            read_result(do_search_hybrid(State, Query, Opts, Vector), State);
        {error, _} = Error ->
            {Error, State}
    end;

%% Storage path (destroy support)
handle_read(get_db_path, #state{config = Config} = State) ->
    DbPath = maps:get(db_path, Config, "priv/barrel_vectordb_data"),
    {{ok, DbPath}, State};

%% BM25 info
handle_read(bm25_info, State) ->
    Result = do_bm25_info(State),
    {Result, State};

%% BM25 compaction
handle_read(bm25_compact, State) ->
    case do_bm25_compact(State) of
        {ok, NewState} ->
            {ok, NewState};
        {error, _} = Error ->
            {Error, State}
    end;

handle_read(_Unknown, State) ->
    {{error, unknown_request}, State}.

%% A search answers now, or hands a scan job to the read path, which runs
%% it outside the store and answers the caller from there.
read_result({scan, Job}, State) -> {scan, Job, State};
read_result(Result, State) -> {Result, State}.

handle_cast(Msg, State) ->
    logger:debug("barrel_vectordb_server ~p: ignoring cast ~p",
                 [self(), Msg]),
    {noreply, State}.

%% A scan process ended: release its snapshot, answer its caller when it
%% died before doing so, and start the next queued scan.
handle_info({'DOWN', Ref, process, _Pid, Reason}, #state{scans = Scans} = State)
  when is_map_key(Ref, Scans) ->
    {{_, Job}, Scans1} = maps:take(Ref, Scans),
    case Reason of
        normal -> end_scan(Job, none);
        _ -> end_scan(Job, {error, {scan_failed, Reason}})
    end,
    {noreply, run_scans(State#state{scans = Scans1})};
%% 'EXIT' signals (init traps exits, so a port ended in the store's
%% context delivers one) and bare messages are never fatal.
handle_info({'EXIT', _Pid, normal}, State) ->
    {noreply, State};
handle_info({'EXIT', Pid, Reason}, State) ->
    logger:warning("barrel_vectordb_server ~p: linked process ~p exited: ~p",
                   [self(), Pid, Reason]),
    {noreply, State};
handle_info(Msg, State) ->
    logger:debug("barrel_vectordb_server ~p: ignoring message ~p",
                 [self(), Msg]),
    {noreply, State}.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%% Process write operations atomically in a single RocksDB batch
process_writes_atomic([], State) ->
    {[], State};
process_writes_atomic(Writes, #state{db = Db, cf_vectors = CfV, cf_metadata = CfM,
                                      cf_text = CfT, cf_hnsw = CfH,
                                      docstore = Docstore, index_seq = Seq0,
                                      index = Index, index_module = Mod, dimension = Dim} = State) ->
    {ok, Batch} = rocksdb:batch(),

    %% The off-heap batch object must be released on every path (commit,
    %% error, or crash), not just left for GC.
    try
    %% First, prepare all embeddings if needed (this is done before batch to avoid
    %% partial writes on embedding failures)
    case prepare_writes(Writes, State) of
        {ok, PreparedWrites} ->
            %% Check if module supports batch insert (e.g., DiskANN)
            SupportsBatchInsert = erlang:function_exported(Mod, insert_batch, 3),

            %% Apply writes to RocksDB batch and collect vectors for index.
            %% DocPairs holds {Id, Text, Metadata} only for an external docstore
            %% (empty for the default, which writes text/metadata into the batch).
            %% Bm25Pairs holds {Id, Text} for successfully applied writes, used to
            %% update the BM25 index after the batch commits (the atomic write path
            %% indexes BM25 here; do_add only covers update/upsert).
            {VectorsForIndex, DocPairs, Bm25Pairs, Replies0} = lists:foldl(
                fun({From, WriteOp, _PreparedData}, {AccVectors, AccDocs, AccBm25, AccReplies}) ->
                    case apply_write_to_rocksdb_batch(WriteOp, Batch, CfV, CfM, CfT, Dim, Docstore) of
                        {ok, {Id, Vector}, Docs} ->
                            {[{Id, Vector} | AccVectors], Docs ++ AccDocs,
                             bm25_pairs_of(WriteOp) ++ AccBm25, [{From, ok} | AccReplies]};
                        {ok, VectorList, Docs} when is_list(VectorList) ->
                            %% Batch insert - return stats
                            Count = length(VectorList),
                            {VectorList ++ AccVectors, Docs ++ AccDocs,
                             bm25_pairs_of(WriteOp) ++ AccBm25,
                             [{From, {ok, #{inserted => Count}}} | AccReplies]};
                        {error, Reason} ->
                            {AccVectors, AccDocs, AccBm25, [{From, {error, Reason}} | AccReplies]}
                    end
                end,
                {[], [], [], []},
                PreparedWrites
            ),

            %% Insert into index (batch or individual)
            case insert_vectors_to_index(lists:reverse(VectorsForIndex), Index, Mod, SupportsBatchInsert) of
                {ok, NewIndex} ->
                    %% Same-batch seq bump keeps load's staleness check
                    %% exact (skipped when nothing was written).
                    Seq1 = case VectorsForIndex of
                        [] -> Seq0;
                        _ ->
                            S1 = Seq0 + 1,
                            ok = rocksdb:batch_put(Batch, CfH,
                                                   ?HNSW_SEQ_KEY, <<S1:64>>),
                            S1
                    end,
                    %% Commit the RocksDB batch atomically, then (for an external
                    %% docstore only) write text/metadata. Vector-first, doc-second.
                    case rocksdb:write_batch(Db, Batch, []) of
                        ok ->
                            %% BM25 indexes text and is independent of the docstore,
                            %% so update it once the rocksdb write succeeds.
                            {ok, NewBM25} = bm25_add_all(State#state.bm25_index,
                                                         lists:reverse(Bm25Pairs)),
                            StateOk = State#state{index = NewIndex, bm25_index = NewBM25,
                                                  index_seq = Seq1},
                            case docstore_multi_put(Docstore, lists:reverse(DocPairs)) of
                                ok ->
                                    Replies = [{reply, From, Reply} || {From, Reply} <- Replies0],
                                    {Replies, StateOk};
                                {error, DsReason} ->
                                    ErrorReplies = [{reply, From, {error, {docstore_error, DsReason}}}
                                                   || {From, _} <- Replies0],
                                    {ErrorReplies, StateOk}
                            end;
                        {error, Reason} ->
                            ErrorReplies = [{reply, From, {error, {db_error, Reason}}}
                                           || {From, _} <- Replies0],
                            {ErrorReplies, maybe_graph_dirty(Mod, State)}
                    end;
                {error, Reason} ->
                    ErrorReplies = [{reply, From, {error, {index_error, Reason}}}
                                   || {From, _} <- Replies0],
                    {ErrorReplies, State}
            end;
        {error, From, Reason, SuccessfulPreps} ->
            %% Embedding failed for one operation, fail that one and process others
            ErrorReply = {reply, From, {error, Reason}},
            case SuccessfulPreps of
                [] ->
                    {[ErrorReply], State};
                _ ->
                    %% Process successful preps
                    {OkReplies, NewState} = process_writes_atomic(
                        [{call, F, Op} || {F, Op, _} <- SuccessfulPreps],
                        State),
                    {[ErrorReply | OkReplies], NewState}
            end
    end
    after
        rocksdb:release_batch(Batch)
    end.

%% Apply write to RocksDB batch only (no index update yet). Returns the vector(s)
%% for the index plus the {Id, Text, Metadata} pairs to write to an external
%% docstore (empty for the default, which writes them into the batch here).
apply_write_to_rocksdb_batch({add_vector, Id, Text, Metadata, Vector}, Batch, CfV, CfM, CfT, Dim, Docstore) ->
    case length(Vector) of
        Dim ->
            VectorBin = encode_vector(Vector),
            ok = rocksdb:batch_put(Batch, CfV, Id, VectorBin),
            DocPairs = put_docdata_to_batch(Docstore, Batch, CfM, CfT, Id, Text, Metadata),
            {ok, {Id, Vector}, DocPairs};
        Other ->
            {error, {dimension_mismatch, Dim, Other}}
    end;
apply_write_to_rocksdb_batch({index_only, Id, _Text, Vector}, Batch, CfV, CfM, CfT, Dim, _Docstore) ->
    case length(Vector) of
        Dim ->
            %% Vector CF only: it stays authoritative for index rebuild.
            %% Clear any stale text/metadata rows from a previous full add
            %% so reads never pair the new vector with old doc data. The
            %% external docstore is never written (the caller owns docs).
            VectorBin = encode_vector(Vector),
            ok = rocksdb:batch_put(Batch, CfV, Id, VectorBin),
            ok = rocksdb:batch_delete(Batch, CfM, Id),
            ok = rocksdb:batch_delete(Batch, CfT, Id),
            {ok, {Id, Vector}, []};
        Other ->
            {error, {dimension_mismatch, Dim, Other}}
    end;
apply_write_to_rocksdb_batch({index_only_batch, Entries}, Batch, CfV, CfM, CfT, Dim, _Docstore) ->
    Results = lists:map(
        fun({Id, _Text, Vector}) ->
            case length(Vector) of
                Dim ->
                    VectorBin = encode_vector(Vector),
                    ok = rocksdb:batch_put(Batch, CfV, Id, VectorBin),
                    ok = rocksdb:batch_delete(Batch, CfM, Id),
                    ok = rocksdb:batch_delete(Batch, CfT, Id),
                    {ok, {Id, Vector}, []};
                Other ->
                    {error, {dimension_mismatch, Dim, Other}}
            end
        end,
        Entries
    ),
    case [E || {error, _} = E <- Results] of
        [] ->
            Vectors = [{Id, Vec} || {ok, {Id, Vec}, _} <- Results],
            {ok, Vectors, []};
        [FirstError | _] ->
            FirstError
    end;
apply_write_to_rocksdb_batch({add_vector_batch, Docs}, Batch, CfV, CfM, CfT, Dim, Docstore) ->
    %% Process batch - collect all vectors
    Results = lists:map(
        fun({Id, Text, Metadata, Vector}) ->
            case length(Vector) of
                Dim ->
                    VectorBin = encode_vector(Vector),
                    ok = rocksdb:batch_put(Batch, CfV, Id, VectorBin),
                    DocPairs = put_docdata_to_batch(Docstore, Batch, CfM, CfT, Id, Text, Metadata),
                    {ok, {Id, Vector}, DocPairs};
                Other ->
                    {error, {dimension_mismatch, Dim, Other}}
            end
        end,
        Docs
    ),
    %% Check for any errors
    case [E || {error, _} = E <- Results] of
        [] ->
            Vectors = [{Id, Vec} || {ok, {Id, Vec}, _} <- Results],
            DocPairs = lists:append([DP || {ok, _, DP} <- Results]),
            {ok, Vectors, DocPairs};
        [FirstError | _] ->
            FirstError
    end.

%% @private For the default (undefined) docstore, write metadata + text into the
%% same RocksDB batch as the vector (atomic) and return no external pairs. For an
%% external docstore, skip the column families and return the pair to write after
%% the batch commits.
put_docdata_to_batch(undefined, Batch, CfM, CfT, Id, Text, Metadata) ->
    MetadataBin = term_to_binary(Metadata),
    ok = rocksdb:batch_put(Batch, CfM, Id, MetadataBin),
    ok = rocksdb:batch_put(Batch, CfT, Id, Text),
    [];
put_docdata_to_batch({_Mod, _Ctx}, _Batch, _CfM, _CfT, Id, Text, Metadata) ->
    [{Id, Text, Metadata}].

%%====================================================================
%% Document backend (text + metadata) helpers
%%====================================================================

%% @private Initialise the document backend from store config. `undefined' keeps
%% text/metadata in this store's RocksDB CFs; otherwise start the configured
%% barrel_vectordb_docstore module.
init_docstore(Name, Config) ->
    case maps:get(docstore, Config, undefined) of
        undefined ->
            undefined;
        {Module, ModConfig} when is_atom(Module), is_map(ModConfig) ->
            start_docstore(Module, Name, ModConfig);
        Module when is_atom(Module) ->
            start_docstore(Module, Name, #{})
    end.

start_docstore(Module, Name, ModConfig) ->
    case Module:init(Name, ModConfig) of
        {ok, Ctx} -> {Module, Ctx};
        {error, Reason} -> error({docstore_init_failed, Module, Reason})
    end.

%% @private Write {Id, Text, Metadata} pairs to an external docstore (no-op for
%% the default, which already wrote them into the RocksDB batch). An empty pair
%% list never touches the backend: index-only writes produce no doc pairs, and
%% read-only backends must not be asked to write nothing.
docstore_multi_put(_Docstore, []) ->
    ok;
docstore_multi_put(undefined, _Pairs) ->
    ok;
docstore_multi_put({Module, Ctx}, Pairs) ->
    Module:multi_put(Ctx, Pairs).

%% @private Fetch one document's metadata + text. Returns {ok, Metadata, Text}.
docstore_get(undefined, Db, CfM, CfT, Id) ->
    case {rocksdb:get(Db, CfM, Id, []), rocksdb:get(Db, CfT, Id, [])} of
        {{ok, MetadataBin}, {ok, Text}} ->
            {ok, binary_to_term(MetadataBin), Text};
        _ ->
            not_found
    end;
docstore_get({Module, Ctx}, _Db, _CfM, _CfT, Id) ->
    case Module:get(Ctx, Id) of
        {ok, Text, Metadata} -> {ok, Metadata, Text};
        not_found -> not_found;
        {error, _} = Err -> Err
    end.

%% @private Add metadata + text deletes to the batch for the default docstore.
delete_docdata_from_batch(undefined, Batch, CfM, CfT, Id) ->
    ok = rocksdb:batch_delete(Batch, CfM, Id),
    ok = rocksdb:batch_delete(Batch, CfT, Id),
    ok;
delete_docdata_from_batch({_Module, _Ctx}, _Batch, _CfM, _CfT, _Id) ->
    ok.

docstore_delete(undefined, _Id) ->
    ok;
docstore_delete({Module, Ctx}, Id) ->
    Module:delete(Ctx, Id).

%% @private Batch-fetch metadata + text for peek, returning two lists in the
%% rocksdb:multi_get shape so combine_peek_results stays backend-agnostic.
docstore_multi_fetch(undefined, Db, CfM, CfT, Keys) ->
    {rocksdb:multi_get(Db, CfM, Keys, []), rocksdb:multi_get(Db, CfT, Keys, [])};
docstore_multi_fetch({Module, Ctx}, _Db, _CfM, _CfT, Keys) ->
    Results = Module:multi_get(Ctx, Keys),
    {[meta_result(R) || R <- Results], [text_result(R) || R <- Results]}.

%% @private Batch-fetch for search, honouring the need-meta / include-text flags.
docstore_search_fetch(Docstore, Db, CfM, CfT, Ids, NeedMeta, IncludeText) ->
    docstore_search_fetch(Docstore, Db, CfM, CfT, Ids, NeedMeta, IncludeText, []).

%% ReadOpts apply to the store's own column families (a scan's snapshot);
%% an external docstore reads its current state.
docstore_search_fetch(undefined, Db, CfM, CfT, Ids, NeedMeta, IncludeText, ReadOpts) ->
    Metas = case NeedMeta of
        true -> rocksdb:multi_get(Db, CfM, Ids, ReadOpts);
        false -> [not_needed || _ <- Ids]
    end,
    Texts = case IncludeText of
        true -> rocksdb:multi_get(Db, CfT, Ids, ReadOpts);
        false -> [not_needed || _ <- Ids]
    end,
    {Metas, Texts};
docstore_search_fetch({Module, Ctx}, _Db, _CfM, _CfT, Ids, NeedMeta, IncludeText, _ReadOpts) ->
    Results = Module:multi_get(Ctx, Ids),
    Metas = case NeedMeta of
        true -> [meta_result(R) || R <- Results];
        false -> [not_needed || _ <- Ids]
    end,
    Texts = case IncludeText of
        true -> [text_result(R) || R <- Results];
        false -> [not_needed || _ <- Ids]
    end,
    {Metas, Texts}.

%% @private Re-encode external docstore results into the CF result shape so the
%% combine_*_results functions (which binary_to_term the metadata) are unchanged.
meta_result({ok, _Text, Metadata}) -> {ok, term_to_binary(Metadata)};
meta_result(_) -> not_found.

text_result({ok, Text, _Metadata}) -> {ok, Text};
text_result(_) -> not_found.

docstore_terminate(undefined) ->
    ok;
docstore_terminate({Module, Ctx}) ->
    Module:terminate(Ctx).

%% Insert vectors to index - use batch insert if available
insert_vectors_to_index([], Index, _Mod, _SupportsBatch) ->
    {ok, Index};
insert_vectors_to_index(Vectors, Index, Mod, true) ->
    %% Use batch insert
    Mod:insert_batch(Index, Vectors, #{});
insert_vectors_to_index(Vectors, Index, Mod, false) ->
    %% Fall back to individual inserts
    lists:foldl(
        fun({Id, Vector}, {ok, AccIndex}) ->
            Mod:insert(AccIndex, Id, Vector);
           (_, {error, _} = Err) ->
            Err
        end,
        {ok, Index},
        Vectors
    ).

%% Prepare writes by computing embeddings where needed
prepare_writes(Writes, State) ->
    prepare_writes(Writes, State, []).

prepare_writes([], _State, Acc) ->
    {ok, lists:reverse(Acc)};
prepare_writes([{call, From, {add, Id, Text, Metadata}} | Rest], State, Acc) ->
    case do_embed(Text, State) of
        {ok, Vector} ->
            prepare_writes(Rest, State, [{From, {add_vector, Id, Text, Metadata, Vector}, prepared} | Acc]);
        {error, Reason} ->
            {error, From, Reason, lists:reverse(Acc)}
    end;
prepare_writes([{call, From, {add_vector, Id, Text, Metadata, Vector}} | Rest], State, Acc) ->
    prepare_writes(Rest, State, [{From, {add_vector, Id, Text, Metadata, Vector}, prepared} | Acc]);
prepare_writes([{call, From, {add_batch, Docs}} | Rest], State, Acc) ->
    case prepare_batch_embeddings(Docs, State) of
        {ok, PreparedDocs} ->
            prepare_writes(Rest, State, [{From, {add_vector_batch, PreparedDocs}, prepared} | Acc]);
        {error, Reason} ->
            {error, From, Reason, lists:reverse(Acc)}
    end;
prepare_writes([{call, From, {add_vector_batch, Docs}} | Rest], State, Acc) ->
    prepare_writes(Rest, State, [{From, {add_vector_batch, Docs}, prepared} | Acc]);
prepare_writes([{call, From, {index_only, _Id, _Text, _Vector} = Op} | Rest], State, Acc) ->
    %% Explicit vector, nothing to embed
    prepare_writes(Rest, State, [{From, Op, prepared} | Acc]);
prepare_writes([{call, From, {index_only_batch, _Entries} = Op} | Rest], State, Acc) ->
    prepare_writes(Rest, State, [{From, Op, prepared} | Acc]).

%% Prepare embeddings for batch add
prepare_batch_embeddings(Docs, State) ->
    Texts = [Text || {_Id, Text, _Meta} <- Docs],
    case do_embed_batch(Texts, State) of
        {ok, Vectors} ->
            PreparedDocs = lists:zipwith(fun({Id, Text, Meta}, Vector) ->
                {Id, Text, Meta, Vector}
            end, Docs, Vectors),
            {ok, PreparedDocs};
        {error, Reason} ->
            {error, Reason}
    end.

terminate(_Reason, #state{db = Db, index = Index, index_module = Mod, cf_hnsw = CfHnsw,
                          bm25_index = BM25, bm25_backend = BM25Backend,
                          docstore = Docstore, config = Config,
                          embed_state = EmbedState} = State) ->
    %% no scan process may read the database once it closes
    ok = stop_scans(State),
    %% Persist index metadata and graph before closing (best effort;
    %% a kill mid-persist just means a rebuild on the next open). A
    %% read-only store leaves its files untouched.
    _ = case maps:get(read_only, Config, false) of
        true ->
            ok;
        _ ->
            _ = persist_index_meta(Db, CfHnsw, Index, Mod),
            persist_index_graph(State)
    end,
    %% Close index if backend supports it (e.g., FAISS releases NIF resources)
    _ = maybe_close_index(Mod, Index),
    %% The disk BM25 backend holds file + nested RocksDB handles
    _ = case {BM25Backend, BM25} of
        {disk, Idx} when Idx =/= undefined ->
            try barrel_vectordb_bm25_disk:close(Idx) catch _:_ -> ok end;
        _ ->
            ok
    end,
    _ = rocksdb:close(Db),
    _ = docstore_terminate(Docstore),
    %% a shared local model stops with its last store (the pool may be
    %% gone already when the node stops)
    _ = try barrel_embed:release(EmbedState) catch exit:_ -> ok end,
    ok.

%% Close index if the backend module supports close/1
maybe_close_index(Mod, Index) ->
    case erlang:function_exported(Mod, close, 1) of
        true -> Mod:close(Index);
        false -> ok
    end.

%%====================================================================
%% Internal Functions - Database
%%====================================================================

%% Initialize RocksDB with column families; read only, nothing is created.
init_rocksdb(DbPath, Env, ReadOnly) ->
    ok = ensure_store_dir(ReadOnly, DbPath),
    Options0 = [{create_if_missing, true}, {create_missing_column_families, true}],
    Options = case Env of
        undefined -> Options0;
        _ -> [{env, Env} | Options0]
    end,

    CfDefs = [
        {?CF_DEFAULT, []},
        {?CF_VECTORS, []},
        {?CF_METADATA, []},
        {?CF_TEXT, []},
        {?CF_HNSW, []}
    ],

    case open_rocksdb(ReadOnly, DbPath, Options, CfDefs) of
        {ok, Db, [_Default, CfVectors, CfMetadata, CfText, CfHnsw]} ->
            {ok, Db, #{
                vectors => CfVectors,
                metadata => CfMetadata,
                text => CfText,
                hnsw => CfHnsw
            }};
        {error, Reason} ->
            {error, Reason}
    end.

ensure_store_dir(true, _DbPath) -> ok;
ensure_store_dir(false, DbPath) -> filelib:ensure_dir(DbPath ++ "/").

open_rocksdb(true, DbPath, Options, CfDefs) ->
    barrel_vectordb_ro:open(DbPath, Options, CfDefs);
open_rocksdb(false, DbPath, Options, CfDefs) ->
    rocksdb:open(DbPath, Options, CfDefs).

%% Load existing index or create a new one; the third element says
%% how the index came to be (new | loaded | rebuilt).
load_or_create_index(Db, CfHandles, Dimension, IndexConfig, IndexModule) ->
    case IndexModule of
        barrel_vectordb_diskann ->
            %% DiskANN manages its own persistence - use open/new directly
            load_or_create_diskann(IndexConfig, Dimension);
        _ ->
            CfHnsw = maps:get(hnsw, CfHandles),
            CfVectors = maps:get(vectors, CfHandles),
            case load_index_graph(Db, CfHnsw, Dimension, IndexConfig,
                                  IndexModule) of
                {ok, Index} ->
                    {ok, Index, loaded};
                not_loadable ->
                    %% Always rebuild from the vectors CF (empty CF =
                    %% fresh index): rebuilding used to be gated on the
                    %% meta blob, so a killed store that never
                    %% checkpointed reopened with an empty index.
                    case rebuild_from_vectors(Db, CfVectors, Dimension, IndexConfig, IndexModule) of
                        {ok, Index} ->
                            Origin = case IndexModule:size(Index) of
                                0 -> new;
                                _ -> rebuilt
                            end,
                            {ok, Index, Origin};
                        {error, _} = Err ->
                            Err
                    end
            end
    end.

%% DiskANN-specific loading: try open existing, else create new; read
%% only, open what is there or fail.
load_or_create_diskann(#{read_only := true, base_path := BasePath} = Config,
                       _Dimension) ->
    Crypto = maps:get(crypto, Config, none),
    case filelib:is_regular(filename:join(BasePath, "diskann.meta")) of
        true ->
            case barrel_vectordb_diskann:open(BasePath, #{crypto => Crypto,
                                                          read_only => true}) of
                {ok, Index} -> {ok, Index, loaded};
                {error, _} = Err -> Err
            end;
        false ->
            {error, {read_only_store_missing, BasePath}}
    end;
load_or_create_diskann(Config, Dimension) ->
    BasePath = maps:get(base_path, Config),
    Crypto = maps:get(crypto, Config, none),
    ok = filelib:ensure_dir(filename:join(BasePath, "dummy")),
    case barrel_vectordb_diskann:open(BasePath, #{crypto => Crypto}) of
        {ok, Index} ->
            {ok, Index, loaded};
        %% key/matrix failures must fail the store open, not silently
        %% recreate a fresh index over the data
        {error, wrong_encryption_key} = Err ->
            Err;
        {error, index_is_encrypted} = Err ->
            Err;
        {error, cannot_encrypt_legacy_index} = Err ->
            Err;
        {error, _} ->
            %% No existing index or failed to open - create new
            case barrel_vectordb_diskann:new(Config#{dimension => Dimension,
                                                     storage_mode => disk}) of
                {ok, Index} -> {ok, Index, new};
                {error, _} = Err -> Err
            end
    end.

%% Persist index metadata
%% FAISS mutates its NIF handle during insert; a failed commit after
%% that leaves the graph ahead of the data, so persisting is unsafe.
maybe_graph_dirty(barrel_vectordb_index_faiss, State) ->
    State#state{graph_dirty = true};
maybe_graph_dirty(_Mod, State) ->
    State.

read_index_seq(Db, CfHnsw) ->
    case rocksdb:get(Db, CfHnsw, ?HNSW_SEQ_KEY, []) of
        {ok, <<Seq:64>>} -> Seq;
        _ -> 0
    end.

%% What must match for a stored graph to be loadable; the canonical
%% term is stored (not a hash) so mismatches are debuggable.
index_fingerprint(barrel_vectordb_index_hnsw, Dim, IndexConfig) ->
    #{v => 1, backend => hnsw, dimension => Dim,
      config => maps:with([m, m_max0, ef_construction, distance_fn,
                           quantization], IndexConfig)};
index_fingerprint(barrel_vectordb_index_faiss, Dim, IndexConfig) ->
    #{v => 1, backend => faiss, dimension => Dim,
      config => maps:with([index_type, metric, nlist, nprobe],
                          IndexConfig)};
index_fingerprint(Mod, Dim, _IndexConfig) ->
    #{v => 1, backend => Mod, dimension => Dim}.

index_config(barrel_vectordb_index_faiss, Config) ->
    maps:get(faiss, Config, #{});
index_config(_Mod, Config) ->
    maps:get(hnsw, Config, #{}).

%% Load the stored graph when it provably matches the vectors CF:
%% exact write seq, same config fingerprint, checksum intact.
load_index_graph(Db, CfHnsw, Dimension, IndexConfig, IndexModule) ->
    case rocksdb:get(Db, CfHnsw, ?HNSW_GRAPH_HEADER_KEY, []) of
        {ok, HeaderBin} ->
            try binary_to_term(HeaderBin) of
                #{v := 1, seq := Seq, fingerprint := Fp, crc32 := Crc,
                  nchunks := NChunks} ->
                    CurSeq = read_index_seq(Db, CfHnsw),
                    CurFp = index_fingerprint(IndexModule, Dimension,
                                              IndexConfig),
                    if
                        Seq =:= CurSeq, Fp =:= CurFp ->
                            load_graph_chunks(Db, CfHnsw, NChunks, Crc,
                                              IndexModule);
                        true ->
                            not_loadable
                    end;
                _Other ->
                    not_loadable
            catch
                _:_ -> not_loadable
            end;
        _ ->
            not_loadable
    end.

load_graph_chunks(Db, CfHnsw, NChunks, Crc, IndexModule) ->
    try
        Chunks = [begin
                      {ok, C} = rocksdb:get(Db, CfHnsw, chunk_key(N), []),
                      C
                  end || N <- lists:seq(0, NChunks - 1)],
        Bin = iolist_to_binary(Chunks),
        Crc = erlang:crc32(Bin),
        case IndexModule:deserialize(Bin) of
            {ok, Index} ->
                {ok, Index};
            {error, Reason} ->
                error_logger:warning_msg(
                    "barrel_vectordb: stored index graph rejected (~p), rebuilding~n",
                    [Reason]),
                not_loadable
        end
    catch
        _:_ -> not_loadable
    end.

chunk_key(N) ->
    <<?HNSW_GRAPH_CHUNK_PREFIX/binary, N:32>>.

chunk_binary(Bin, Size) when byte_size(Bin) =< Size ->
    [Bin];
chunk_binary(Bin, Size) ->
    <<C:Size/binary, Rest/binary>> = Bin,
    [C | chunk_binary(Rest, Size)].

%% Persist the serialized graph in ONE batch (delete-range of old
%% chunks + chunk puts + header) so a crash never mixes generations.
persist_index_graph(#state{graph_dirty = true, db = Db,
                           cf_hnsw = CfHnsw}) ->
    %% The in-RAM graph may not match committed data: drop the header
    %% so the next open rebuilds.
    _ = rocksdb:delete(Db, CfHnsw, ?HNSW_GRAPH_HEADER_KEY, []),
    {error, graph_dirty};
persist_index_graph(#state{index_module = barrel_vectordb_diskann}) ->
    ok;
persist_index_graph(#state{db = Db, cf_hnsw = CfHnsw, index = Index,
                           index_module = Mod, dimension = Dim,
                           config = Config, index_seq = Seq}) ->
    try Mod:serialize(Index) of
        Bin when is_binary(Bin) ->
            Chunks = chunk_binary(Bin, ?GRAPH_CHUNK_SIZE),
            Header = term_to_binary(#{v => 1, seq => Seq,
                fingerprint => index_fingerprint(Mod, Dim,
                                                 index_config(Mod, Config)),
                crc32 => erlang:crc32(Bin),
                nchunks => length(Chunks),
                total_size => byte_size(Bin)}),
            {ok, Batch} = rocksdb:batch(),
            try
                ok = rocksdb:batch_delete_range(Batch, CfHnsw,
                        ?HNSW_GRAPH_CHUNK_PREFIX,
                        <<?HNSW_GRAPH_CHUNK_PREFIX/binary,
                          16#FFFFFFFF:32>>),
                _ = lists:foldl(
                    fun(C, N) ->
                        ok = rocksdb:batch_put(Batch, CfHnsw,
                                               chunk_key(N), C),
                        N + 1
                    end, 0, Chunks),
                ok = rocksdb:batch_put(Batch, CfHnsw,
                                       ?HNSW_GRAPH_HEADER_KEY, Header),
                rocksdb:write_batch(Db, Batch, [])
            after
                rocksdb:release_batch(Batch)
            end
    catch
        Class:Reason ->
            error_logger:warning_msg(
                "barrel_vectordb: index persist failed: ~p:~p~n",
                [Class, Reason]),
            {error, {persist_failed, Reason}}
    end.

persist_index_meta(Db, CfHnsw, Index, Mod) ->
    %% Use the index module's info function to get metadata
    Info = Mod:info(Index),
    Meta = #{
        size => maps:get(size, Info, Mod:size(Index)),
        dimension => maps:get(dimension, Info, undefined),
        backend => maps:get(backend, Info, hnsw)
    },
    Binary = term_to_binary(Meta),
    rocksdb:put(Db, CfHnsw, ?HNSW_META_KEY, Binary, []).

%% Rebuild index from stored vectors (index is in-memory only, rebuilt from RocksDB)
rebuild_from_vectors(Db, CfVectors, Dimension, IndexConfig, IndexModule) ->
    case IndexModule:new(IndexConfig#{dimension => Dimension}) of
        {ok, Index} ->
            case rocksdb:iterator(Db, CfVectors, []) of
                {ok, Iter} ->
                    try
                        rebuild_loop(Iter, rocksdb:iterator_move(Iter, first), Index, IndexModule)
                    after
                        rocksdb:iterator_close(Iter)
                    end;
                {error, _} ->
                    {ok, Index}
            end;
        {error, _} = Error ->
            Error
    end.

rebuild_loop(_Iter, {error, _}, Index, _Mod) ->
    {ok, Index};
rebuild_loop(Iter, {ok, Key, VectorBin}, Index, Mod) ->
    Vector = decode_vector(VectorBin),
    case Mod:insert(Index, Key, Vector) of
        {ok, NewIndex} ->
            rebuild_loop(Iter, rocksdb:iterator_move(Iter, next), NewIndex, Mod);
        {error, Reason} ->
            error_logger:warning_msg("Failed to insert vector ~p during rebuild: ~p~n",
                                     [Key, Reason]),
            rebuild_loop(Iter, rocksdb:iterator_move(Iter, next), Index, Mod)
    end.

%%====================================================================
%% Internal Functions - Operations
%%====================================================================

%% Embed text using the configured provider
do_embed(Text, #state{embed_state = EmbedState}) ->
    barrel_embed:embed(Text, EmbedState).

%% Embed batch of texts
do_embed_batch(Texts, #state{embed_state = EmbedState}) ->
    barrel_embed:embed_batch(Texts, EmbedState).

%% Add a document
%% Returns {ok, State} | {error, Reason, State}: post-commit failures
%% carry the committed index/seq so it never goes stale vs the data.
do_add(Id, Text, Metadata, Vector, #state{db = Db, cf_vectors = CfV,
                                          cf_metadata = CfM, cf_text = CfT,
                                          cf_hnsw = CfH, index_seq = Seq0,
                                          index = Index, index_module = Mod,
                                          bm25_index = BM25Index,
                                          docstore = Docstore} = State) ->
    VectorBin = encode_vector(Vector),

    {ok, Batch} = rocksdb:batch(),
    try
        ok = rocksdb:batch_put(Batch, CfV, Id, VectorBin),
        DocPairs = put_docdata_to_batch(Docstore, Batch, CfM, CfT, Id, Text, Metadata),

        case Mod:insert(Index, Id, Vector) of
            {ok, NewIndex} ->
                Seq1 = Seq0 + 1,
                ok = rocksdb:batch_put(Batch, CfH, ?HNSW_SEQ_KEY,
                                       <<Seq1:64>>),
                case rocksdb:write_batch(Db, Batch, []) of
                    ok ->
                        StateOk = State#state{index = NewIndex,
                                              index_seq = Seq1},
                        case docstore_multi_put(Docstore, DocPairs) of
                            ok ->
                                case bm25_add(BM25Index, Id, Text) of
                                    {ok, NewBM25Index} ->
                                        {ok, StateOk#state{bm25_index = NewBM25Index}};
                                    {error, Reason} ->
                                        {error, {bm25_error, Reason},
                                         StateOk}
                                end;
                            {error, DsReason} ->
                                {error, {docstore_error, DsReason},
                                 StateOk}
                        end;
                    {error, Reason} ->
                        {error, {db_error, Reason},
                         maybe_graph_dirty(Mod, State)}
                end;
            {error, Reason} ->
                {error, Reason, State}
        end
    after
        rocksdb:release_batch(Batch)
    end.

%% Get a document

%% Embed the new text before touching the old entry, so a failed embed
%% leaves the entry as it was.
replace_entry(Id, Text, Metadata, State) ->
    case do_embed(Text, State) of
        {ok, Vector} ->
            case do_delete(Id, State) of
                {ok, State1} ->
                    case do_add(Id, Text, Metadata, Vector, State1) of
                        {ok, NewState} ->
                            {ok, NewState};
                        {error, Reason, NewState} ->
                            {{error, Reason}, NewState}
                    end;
                {error, Reason, State1} ->
                    {{error, Reason}, State1}
            end;
        {error, _} = Error ->
            {Error, State}
    end.

do_get(Id, #state{db = Db, cf_vectors = CfV, cf_metadata = CfM, cf_text = CfT,
                  docstore = Docstore}) ->
    case rocksdb:get(Db, CfV, Id, []) of
        {ok, VectorBin} ->
            case docstore_get(Docstore, Db, CfM, CfT, Id) of
                {ok, Metadata, Text} ->
                    {ok, #{
                        key => Id,
                        vector => decode_vector(VectorBin),
                        metadata => Metadata,
                        text => Text
                    }};
                not_found ->
                    {error, incomplete_data};
                {error, Reason} ->
                    {error, Reason}
            end;
        not_found ->
            not_found;
        {error, Reason} ->
            {error, {db_error, Reason}}
    end.

%% Delete a document
%% Returns {ok, State} | {error, Reason, State} (see do_add). The
%% index mutates before the commit so both stay in step.
do_delete(Id, #state{db = Db, cf_vectors = CfV, cf_metadata = CfM,
                     cf_text = CfT, cf_hnsw = CfH, index = Index, index_module = Mod,
                     index_seq = Seq0,
                     bm25_index = BM25Index, docstore = Docstore} = State) ->
    {ok, Batch} = rocksdb:batch(),
    try
        ok = rocksdb:batch_delete(Batch, CfV, Id),
        ok = delete_docdata_from_batch(Docstore, Batch, CfM, CfT, Id),
        %% Legacy per-id graph keys; never touch the reserved ones.
        case Id of
            <<"__hnsw_", _/binary>> -> ok;
            _ -> ok = rocksdb:batch_delete(Batch, CfH, Id)
        end,

        case Mod:delete(Index, Id) of
            {ok, NewIndex} ->
                Seq1 = Seq0 + 1,
                ok = rocksdb:batch_put(Batch, CfH, ?HNSW_SEQ_KEY,
                                       <<Seq1:64>>),
                case rocksdb:write_batch(Db, Batch, []) of
                    ok ->
                        {ok, NewBM25Index} = bm25_remove(BM25Index, Id),
                        StateOk = State#state{index = NewIndex,
                                              index_seq = Seq1,
                                              bm25_index = NewBM25Index},
                        case docstore_delete(Docstore, Id) of
                            ok ->
                                {ok, StateOk};
                            {error, DsReason} ->
                                {error, {docstore_error, DsReason},
                                 StateOk}
                        end;
                    {error, Reason} ->
                        {error, {db_error, Reason},
                         maybe_graph_dirty(Mod, State)}
                end;
            {error, Reason} ->
                {error, Reason, State}
        end
    after
        rocksdb:release_batch(Batch)
    end.

%% Peek at documents (sample without search)
%% Optimized: collect keys from iterator, then batch fetch metadata/text
do_peek(Limit, #state{db = Db, cf_vectors = CfV, cf_metadata = CfM, cf_text = CfT,
                      docstore = Docstore}) ->
    case rocksdb:iterator(Db, CfV, []) of
        {ok, Iter} ->
            try
                %% Phase 1: Collect keys and vectors from iterator
                KeyVectors = collect_keys(Iter, rocksdb:iterator_move(Iter, first), Limit, []),
                case KeyVectors of
                    [] ->
                        {ok, []};
                    _ ->
                        %% Phase 2: Batch fetch metadata and text (from CFs or docstore)
                        Keys = [K || {K, _} <- KeyVectors],
                        {MetaResults, TextResults} =
                            docstore_multi_fetch(Docstore, Db, CfM, CfT, Keys),
                        %% Phase 3: Combine results
                        Docs = combine_peek_results(KeyVectors, MetaResults, TextResults, []),
                        {ok, Docs}
                end
            after
                rocksdb:iterator_close(Iter)
            end;
        {error, _} ->
            {ok, []}
    end.

%% Collect keys and vector binaries from iterator
collect_keys(_Iter, _, 0, Acc) ->
    lists:reverse(Acc);
collect_keys(_Iter, {error, _}, _Limit, Acc) ->
    lists:reverse(Acc);
collect_keys(Iter, {ok, Key, VectorBin}, Limit, Acc) ->
    collect_keys(Iter, rocksdb:iterator_move(Iter, next), Limit - 1, [{Key, VectorBin} | Acc]).

%% Combine key-vectors with batched metadata/text results
combine_peek_results([], [], [], Acc) ->
    lists:reverse(Acc);
combine_peek_results([{Key, VectorBin} | KVs], [MetaResult | Ms], [TextResult | Ts], Acc) ->
    case {MetaResult, TextResult} of
        {{ok, MetadataBin}, {ok, Text}} ->
            Doc = #{
                key => Key,
                vector => decode_vector(VectorBin),
                metadata => binary_to_term(MetadataBin),
                text => Text
            },
            combine_peek_results(KVs, Ms, Ts, [Doc | Acc]);
        _ ->
            %% Skip documents with missing metadata or text
            combine_peek_results(KVs, Ms, Ts, Acc)
    end.

%% Search for similar documents
%% Options:
%%   - k: number of results (default 5)
%%   - filter: function to filter by metadata
%%   - include_text: include text in results (default true)
%%   - include_metadata: include metadata in results (default true)
do_search(QueryVector, #{filter := Filter} = Opts, State) ->
    try scoped_vectors(QueryVector, Filter, Opts, State)
    catch throw:{scope_error, Reason} -> {error, Reason} end;
do_search(QueryVector, Opts, #state{db = Db, index = Index, index_module = Mod,
                                     cf_metadata = CfM, cf_text = CfT,
                                     docstore = Docstore}) ->
    K = maps:get(k, Opts, 5),
    IndexResults = Mod:search(Index, QueryVector, K, Opts),

    case IndexResults of
        [] ->
            {ok, []};
        _ ->
            %% Extract IDs and distances
            {Ids, Distances} = lists:unzip(IndexResults),

            %% Check what data to include
            IncludeText = maps:get(include_text, Opts, true),
            IncludeMeta = maps:get(include_metadata, Opts, true),

            {MetaResults, TextResults} =
                docstore_search_fetch(Docstore, Db, CfM, CfT, Ids, IncludeMeta, IncludeText),

            %% Combine results
            Results = combine_search_results(Ids, Distances, MetaResults, TextResults,
                                             IncludeText, IncludeMeta),
            {ok, Results}
    end.

%% A scoped search ranks with the unscoped index first and keeps the
%% nearest eligible neighbors in rank order, reading metadata only for the
%% candidates it reaches. When that finds fewer than K, it scans the
%% stored vectors, which is exact but reads the whole store.
scoped_vectors(Query, Filter, Opts, #state{index_module = Mod, index = Index,
                                          dimension = Dim} = State)
  when length(Query) =:= Dim ->
    K = maps:get(k, Opts, 5),
    N = Mod:size(Index),
    Ef = maps:get(ef_search, Opts, 0),
    L = maps:get(l_search, Opts, 0),
    SearchOpts = maps:remove(filter, Opts),
    %% HNSW widens with ef_search, DiskANN with l_search: it returns at most
    %% that many results
    Rank = fun(Ask) ->
        Mod:search(Index, Query, Ask, SearchOpts#{ef_search => max(Ask, Ef),
                                                  l_search => max(Ask, L)})
    end,
    %% fewer hits than asked means the index has no more only when it was
    %% asked for all of them
    Complete = fun(Hits, Ask) -> length(Hits) < Ask andalso Ask >= N end,
    case scoped_rank(Rank, Complete, K, widen_cap(K, N), Filter, State) of
        {ok, Hits} ->
            {ok, hydrate_hybrid_results([{Id, 1.0 - D} || {Id, D} <- Hits], Opts, State)};
        widen_exhausted ->
            {scan, #{query => Query, filter => Filter, k => K, opts => Opts,
                     metric => scoped_metric(Mod, Index),
                     then => fun(Result, _Ctx) -> Result end}}
    end;
scoped_vectors(Query, _, _, #state{dimension = Dim}) ->
    {error, {dimension_mismatch, Dim, length(Query)}}.

%% How many candidates a scoped search asks the unscoped ranking for before
%% it falls back to scanning: 4 times K at first, then 4 times more each
%% round, up to a quarter of the store and at most 4096.
widen_cap(K, N) ->
    max(4 * K, min(4096, N div 4)).

scoped_rank(Rank, Complete, K, Cap, Filter, State) ->
    scoped_rank(Rank, Complete, K, min(4 * K, Cap), Cap, Filter, #{}, State).

scoped_rank(Rank, Complete, K, Ask, Cap, Filter, Seen, State) ->
    Hits = Rank(Ask),
    {Picked, Seen1} = pick_eligible(Hits, K, Filter, Seen, State),
    case length(Picked) =:= K orelse Complete(Hits, Ask) of
        true -> {ok, Picked};
        false when Ask >= Cap -> widen_exhausted;
        false -> scoped_rank(Rank, Complete, K, min(4 * Ask, Cap), Cap, Filter, Seen1, State)
    end.

%% The first K eligible hits, in rank order. Metadata is read in batches
%% and only until K pass; `Seen' keeps the answers across widening rounds.
pick_eligible(Hits, K, Filter, Seen, State) ->
    pick_eligible(Hits, K, Filter, Seen, State, 0, []).

pick_eligible(_, K, _, Seen, _, K, Acc) ->
    {lists:reverse(Acc), Seen};
pick_eligible([], _, _, Seen, _, _, Acc) ->
    {lists:reverse(Acc), Seen};
pick_eligible(Hits, K, Filter, Seen, State, Count, Acc) ->
    {Chunk, Rest} = lists:split(min(max(32, K), length(Hits)), Hits),
    New = lists:usort([Id || {Id, _} <- Chunk, not is_map_key(Id, Seen)]),
    Seen1 = maps:merge(Seen, maps:from_list(lists:zip(New, eligible_ids(New, Filter, State)))),
    {Count1, Acc1} = lists:foldl(
        fun({Id, _} = Hit, {C, A}) when C < K ->
                case maps:get(Id, Seen1) of
                    true -> {C + 1, [Hit | A]};
                    false -> {C, A}
                end;
           (_, CA) -> CA
        end, {Count, Acc}, Chunk),
    pick_eligible(Rest, K, Filter, Seen1, State, Count1, Acc1).

%% The exact scoped search: every stored vector, its metadata read in
%% batches, keeping at most K winners. It runs in a scan process (see
%% start_scan/3), reading the snapshot in the context's read options, and
%% stops between batches once its caller is gone.
scan_scope(#{query := Query, filter := Filter, k := K, opts := Opts, metric := Metric,
             caller_mon := CallerMon},
           #state{db = Db, cf_vectors = V, read_opts = ReadOpts} = Ctx) ->
    Q = encode_vector(Query),
    Flush = fun(Chunk, Best) ->
        receive {'DOWN', CallerMon, process, _, _} -> exit(normal)
        after 0 -> ok
        end,
        Oks = eligible_ids([Id || {Id, _} <- Chunk], Filter, Ctx),
        lists:foldl(
            fun({{Id, Vec}, true}, B) ->
                    Next = gb_sets:add({scoped_distance(Metric, Q, Vec), Id}, B),
                    case gb_sets:size(Next) > K of
                        true -> element(2, gb_sets:take_largest(Next));
                        false -> Next
                    end;
               ({_, false}, B) -> B
            end, Best, lists:zip(Chunk, Oks))
    end,
    case rocksdb:iterator(Db, V, [{fill_cache, false} | ReadOpts]) of
        {ok, Iter} ->
            try
                Best = scan_vectors(Iter, rocksdb:iterator_move(Iter, first), Flush, [], 0,
                                    gb_sets:empty()),
                Pairs = [{Id, 1.0 - D} || {D, Id} <- gb_sets:to_list(Best)],
                {ok, hydrate_hybrid_results(Pairs, Opts, Ctx)}
            after rocksdb:iterator_close(Iter) end;
        Error -> Error
    end.

%% Queue a scan job with its caller and a snapshot of the store as of this
%% call, so the scan sees every write applied before it and none after.
start_scan(Job, From, #state{db = Db, scan_queue = Queue} = State) ->
    Snapshot = case rocksdb:snapshot(Db) of
        {ok, Snap} -> Snap;
        _ -> undefined   %% a read-only store takes no writes
    end,
    run_scans(State#state{scan_queue = queue:in(Job#{from => From, snapshot => Snapshot},
                                                 Queue)}).

%% Start queued scans up to max_scans, dropping those whose caller is gone.
run_scans(#state{scans = Scans, max_scans = Max, scan_queue = Queue} = State)
  when map_size(Scans) < Max ->
    case queue:out(Queue) of
        {empty, _} ->
            State;
        {{value, #{from := {Caller, _}} = Job}, Queue1} ->
            case is_process_alive(Caller) of
                false ->
                    end_scan(Job, none),
                    run_scans(State#state{scan_queue = Queue1});
                true ->
                    Ctx = scan_ctx(Job, State),
                    {Pid, Ref} = spawn_monitor(fun() -> scan_worker(Job, Ctx) end),
                    run_scans(State#state{scans = Scans#{Ref => {Pid, Job}},
                                          scan_queue = Queue1})
            end
    end;
run_scans(State) ->
    State.

%% What a scan process needs of the store: its handles and docstore, with
%% the in-memory indexes left out so they are not copied, and its own
%% snapshot as read option.
scan_ctx(#{snapshot := Snapshot}, State) ->
    State#state{index = undefined, bm25_index = undefined, embed_state = #{},
                scans = #{}, scan_queue = queue:new(),
                read_opts = case Snapshot of
                    undefined -> [];
                    _ -> [{snapshot, Snapshot}]
                end}.

scan_worker(#{from := {Caller, _} = From, then := Then} = Job, Ctx) ->
    CallerMon = erlang:monitor(process, Caller),
    Reply = try Then(scan_scope(Job#{caller_mon => CallerMon}, Ctx), Ctx)
            catch throw:{scope_error, Reason} -> {error, Reason}
            end,
    gen_server:reply(From, Reply).

%% A scan is over: release its snapshot, and answer its caller unless the
%% scan process already did.
end_scan(#{from := From, snapshot := Snapshot}, Reply) ->
    _ = Snapshot =:= undefined orelse rocksdb:release_snapshot(Snapshot),
    _ = Reply =:= none orelse gen_server:reply(From, Reply),
    ok.

%% The store is stopping: end every scan, running or queued, before its
%% database closes.
stop_scans(#state{scans = Scans, scan_queue = Queue}) ->
    maps:foreach(
        fun(Ref, {Pid, Job}) ->
            exit(Pid, kill),
            receive {'DOWN', Ref, process, Pid, _} -> ok end,
            end_scan(Job, {error, closed})
        end, Scans),
    lists:foreach(fun(Job) -> end_scan(Job, {error, closed}) end, queue:to_list(Queue)).

-define(SCAN_BATCH, 256).

scan_vectors(_, {error, invalid_iterator}, Flush, Chunk, _, Best) ->
    Flush(lists:reverse(Chunk), Best);
scan_vectors(_, {error, Reason}, _, _, _, _) ->
    throw({scope_error, Reason});
scan_vectors(Iter, {ok, Id, Vec}, Flush, Chunk, N, Best) when N + 1 >= ?SCAN_BATCH ->
    Best1 = Flush(lists:reverse([{Id, Vec} | Chunk]), Best),
    scan_vectors(Iter, rocksdb:iterator_move(Iter, next), Flush, [], 0, Best1);
scan_vectors(Iter, {ok, Id, Vec}, Flush, Chunk, N, Best) ->
    scan_vectors(Iter, rocksdb:iterator_move(Iter, next), Flush, [{Id, Vec} | Chunk], N + 1, Best).

%% A reopened disk index carries its original metric even if the caller
%% omits that option on reopen.
scoped_metric(barrel_vectordb_diskann, Index) ->
    barrel_vectordb_diskann:distance_metric(Index);
scoped_metric(barrel_vectordb_index_hnsw, Index) ->
    #{config := #{distance_fn := Metric}} = barrel_vectordb_index_hnsw:info(Index),
    Metric;
scoped_metric(barrel_vectordb_index_faiss, Index) ->
    case barrel_vectordb_index_faiss:info(Index) of
        #{distance_fn := euclidean} -> squared_l2;
        #{distance_fn := cosine} -> cosine
    end.

scoped_distance(cosine, Q, V) -> barrel_vectordb_distance:cosine_distance(Q, V);
scoped_distance(normalized_cosine, Q, V) -> barrel_vectordb_distance:cosine_distance_normalized(Q, V);
scoped_distance(squared_l2, Q, V) ->
    D = barrel_vectordb_distance:euclidean_distance(Q, V),
    D * D;
scoped_distance(euclidean, Q, V) -> barrel_vectordb_distance:euclidean_distance(Q, V).

%% Whether each of Ids passes Filter, from one batched metadata read. A
%% missing row is empty metadata, like an index-only entry.
eligible_ids([], _Filter, _State) ->
    [];
eligible_ids(Ids, Filter, State) ->
    [passes(Filter, Meta) || Meta <- batch_metadata(Ids, State)].

eligible(Id, Filter, State) ->
    [Ok] = eligible_ids([Id], Filter, State),
    Ok.

batch_metadata(Ids, #state{docstore = undefined, db = Db, cf_metadata = Cf,
                            read_opts = ReadOpts}) ->
    [case R of
         {ok, Bin} -> binary_to_term(Bin);
         not_found -> #{};
         {error, Reason} -> throw({scope_error, Reason})
     end || R <- rocksdb:multi_get(Db, Cf, Ids, ReadOpts)];
batch_metadata(Ids, #state{docstore = {Module, Ctx}}) ->
    [case R of
         {ok, _Text, Meta} -> Meta;
         not_found -> #{};
         {error, Reason} -> throw({scope_error, Reason})
     end || R <- Module:multi_get(Ctx, Ids)].

passes(Filter, Meta) ->
    try Filter(Meta) of
        B when is_boolean(B) -> B;
        _ -> throw({scope_error, invalid_filter})
    catch _:_ -> throw({scope_error, invalid_filter}) end.

%% Combine HNSW results with fetched metadata/text
combine_search_results(Ids, Distances, MetaResults, TextResults, IncludeText, IncludeMeta) ->
    combine_search_results(Ids, Distances, MetaResults, TextResults,
                           IncludeText, IncludeMeta, []).

combine_search_results([], [], [], [], _IncludeText, _IncludeMeta, Acc) ->
    lists:reverse(Acc);
combine_search_results([Id | Ids], [Distance | Distances],
                       [MetaRes | MetaResults], [TextRes | TextResults],
                       IncludeText, IncludeMeta, Acc) ->
    %% Parse metadata if available. A missing row is NOT an error: index-only
    %% entries store no metadata (their doc data lives elsewhere), so they
    %% filter and return as empty metadata. Only fetch errors drop the hit.
    Metadata = case MetaRes of
        {ok, MetadataBin} -> binary_to_term(MetadataBin);
        not_needed -> #{};
        not_found -> #{};
        _ -> undefined
    end,

    %% Parse text if available
    Text = case TextRes of
        {ok, TextBin} -> TextBin;
        not_needed -> undefined;
        _ -> undefined
    end,

    case Metadata =/= undefined of
        true ->
            %% Build result map with only requested fields
            Result0 = #{key => Id, score => 1.0 - Distance},
            Result1 = case IncludeText of
                true when Text =/= undefined -> Result0#{text => Text};
                _ -> Result0
            end,
            Result2 = case IncludeMeta of
                true when Metadata =/= undefined -> Result1#{metadata => Metadata};
                _ -> Result1
            end,
            combine_search_results(Ids, Distances, MetaResults, TextResults,
                                   IncludeText, IncludeMeta, [Result2 | Acc]);
        false ->
            combine_search_results(Ids, Distances, MetaResults, TextResults,
                                   IncludeText, IncludeMeta, Acc)
    end.

%%====================================================================
%% Internal Functions - Encoding
%%====================================================================

%% Use 32-bit floats for 50% storage reduction (standard for similarity search)
encode_vector(Vector) when is_list(Vector) ->
    << <<F:32/float-little>> || F <- Vector >>.

decode_vector(Binary) ->
    [F || <<F:32/float-little>> <= Binary].

%%====================================================================
%% Internal Functions - BM25
%%====================================================================

%% Initialize BM25 index based on backend type
init_bm25(_DbPath, none, _Config, _Crypto) ->
    {ok, undefined};
init_bm25(_DbPath, memory, Config, _Crypto) ->
    BM25Config = maps:get(bm25, Config, #{}),
    Index = barrel_vectordb_bm25:new(BM25Config),
    {ok, Index};
init_bm25(DbPath, disk, Config, Crypto) ->
    BM25Config = maps:get(bm25_disk, Config, #{}),
    BasePath = maps:get(base_path, BM25Config, filename:join(DbPath, "bm25")),
    ReadOnly = read_only(Config),
    FinalConfig = BM25Config#{base_path => BasePath, crypto => Crypto,
                              read_only => ReadOnly},
    %% Try to open existing index or create new
    case {filelib:is_dir(BasePath), ReadOnly} of
        {true, _} ->
            barrel_vectordb_bm25_disk:open(BasePath, FinalConfig);
        {false, true} ->
            {error, {read_only_store_missing, BasePath}};
        {false, false} ->
            barrel_vectordb_bm25_disk:new(FinalConfig)
    end.

%% The disk indexes a backup copies, under their default subdirectory.
backup_indexes(#state{bm25_backend = Bm25, bm25_index = Bm25Index,
                      index_module = Mod, index = Index}) ->
    [{"bm25", fun(D) -> barrel_vectordb_bm25_disk:backup(Bm25Index, D) end}
     || Bm25 =:= disk, Bm25Index =/= undefined]
    ++ [{"diskann", fun(D) -> barrel_vectordb_diskann:backup(Index, D) end}
        || Mod =:= barrel_vectordb_diskann].

%% A read-only disk index that needs a rebuild cannot be served.
open_bm25(#state{bm25_backend = disk, bm25_index = Index,
                 config = #{read_only := true}} = State) ->
    case barrel_vectordb_bm25_disk:rebuild_required(Index) of
        true ->
            _ = barrel_vectordb_bm25_disk:close(Index),
            _ = rocksdb:close(State#state.db),
            {stop, {read_only_upgrade_needed, bm25_rebuild}};
        false ->
            {ok, State}
    end;
open_bm25(State) ->
    {ok, maybe_rebuild_bm25(State)}.

%% The memory index starts empty, and a disk index written before the
%% durable format opens empty: both are rebuilt from the stored text.
maybe_rebuild_bm25(#state{bm25_backend = memory} = State) ->
    rebuild_bm25(State);
maybe_rebuild_bm25(#state{bm25_backend = disk, bm25_index = Index} = State) ->
    case barrel_vectordb_bm25_disk:rebuild_required(Index) of
        true ->
            {ok, Index1} = barrel_vectordb_bm25_disk:reset(Index),
            #state{bm25_index = Index2} = State1 =
                rebuild_bm25(State#state{bm25_index = Index1}),
            {ok, Index3} = barrel_vectordb_bm25_disk:mark_rebuilt(Index2),
            State1#state{bm25_index = Index3};
        false ->
            State
    end;
maybe_rebuild_bm25(State) ->
    State.

%% Walk the vectors CF (the authoritative id list) and index each
%% document's text from the text CF or the docstore. Index-only writes
%% on the default docstore keep no text, so they cannot be rebuilt.
rebuild_bm25(#state{db = Db, cf_vectors = CfV} = State) ->
    {ok, Iter} = rocksdb:iterator(Db, CfV, []),
    try
        {State1, Missing} = rebuild_bm25_loop(
                              Iter, rocksdb:iterator_move(Iter, first), [], 0, State, 0),
        _ = case Missing of
            0 -> ok;
            _ -> logger:warning("barrel_vectordb ~p: ~b documents have no stored "
                                "text and are missing from the BM25 index",
                                [State#state.name, Missing])
        end,
        State1
    after
        rocksdb:iterator_close(Iter)
    end.

rebuild_bm25_loop(Iter, {ok, Key, _}, Keys, ?BM25_REBUILD_CHUNK, State, Missing) ->
    {State1, Missing1} = rebuild_bm25_chunk(lists:reverse(Keys), State, Missing),
    rebuild_bm25_loop(Iter, rocksdb:iterator_move(Iter, next), [Key], 1, State1, Missing1);
rebuild_bm25_loop(Iter, {ok, Key, _}, Keys, N, State, Missing) ->
    rebuild_bm25_loop(Iter, rocksdb:iterator_move(Iter, next), [Key | Keys], N + 1,
                      State, Missing);
rebuild_bm25_loop(_Iter, {error, _}, Keys, _N, State, Missing) ->
    rebuild_bm25_chunk(lists:reverse(Keys), State, Missing).

rebuild_bm25_chunk([], State, Missing) ->
    {State, Missing};
rebuild_bm25_chunk(Keys, #state{db = Db, cf_metadata = CfM, cf_text = CfT,
                                docstore = Docstore, bm25_index = Index} = State,
                   Missing) ->
    {_Metas, Texts} = docstore_multi_fetch(Docstore, Db, CfM, CfT, Keys),
    Found = [{Key, Text} || {Key, {ok, Text}} <- lists:zip(Keys, Texts)],
    {ok, Index1} = bm25_add_all(Index, [P || {_, Text} = P <- Found, Text =/= <<>>]),
    {State#state{bm25_index = Index1}, Missing + length(Keys) - length(Found)}.

%% Add document to BM25 index
%% Extract the {Id, Text} pairs a write contributes to the BM25 index. Writes
%% reaching the atomic path are always add_vector / add_vector_batch (auto-embed
%% adds are rewritten to these in prepare_writes).
bm25_pairs_of({add_vector, Id, Text, _Metadata, _Vector}) ->
    [{Id, Text}];
bm25_pairs_of({add_vector_batch, Docs}) ->
    [{Id, Text} || {Id, Text, _Metadata, _Vector} <- Docs];
bm25_pairs_of({index_only, Id, Text, _Vector}) when Text =/= <<>> ->
    %% Text is used transiently for BM25 and then dropped (not stored).
    [{Id, Text}];
bm25_pairs_of({index_only_batch, Entries}) ->
    [{Id, Text} || {Id, Text, _Vector} <- Entries, Text =/= <<>>];
bm25_pairs_of(_) ->
    [].

%% Fold bm25_add over a list of {Id, Text} pairs, threading the index. A no-op
%% (returns the unchanged index) when BM25 is disabled.
bm25_add_all(Index, []) ->
    {ok, Index};
bm25_add_all(Index, [{Id, Text} | Rest]) ->
    case bm25_add(Index, Id, Text) of
        {ok, NewIndex} -> bm25_add_all(NewIndex, Rest);
        {error, _} = Err -> Err
    end.

bm25_add(undefined, _Id, _Text) ->
    {ok, undefined};
bm25_add(Index, Id, Text) when is_map(Index) ->
    %% In-memory BM25 (returns new index, not {ok, Index})
    NewIndex = barrel_vectordb_bm25:add(Index, Id, Text),
    {ok, NewIndex};
bm25_add(Index, Id, Text) ->
    %% Disk BM25 (returns {ok, NewIndex})
    barrel_vectordb_bm25_disk:add(Index, Id, Text).

%% Remove document from BM25 index
bm25_remove(undefined, _Id) ->
    {ok, undefined};
bm25_remove(Index, Id) when is_map(Index) ->
    %% In-memory BM25
    NewIndex = barrel_vectordb_bm25:remove(Index, Id),
    {ok, NewIndex};
bm25_remove(Index, Id) ->
    %% Disk BM25
    case barrel_vectordb_bm25_disk:remove(Index, Id) of
        {ok, NewIndex} -> {ok, NewIndex};
        {error, not_found} -> {ok, Index}
    end.

%% Search BM25 index
do_search_bm25(#state{bm25_index = undefined}, _Query, _Opts) ->
    {error, bm25_not_enabled};
do_search_bm25(#state{bm25_index = Index, bm25_backend = Backend} = State, Query, Opts) ->
    Mod = case Backend of
        memory -> barrel_vectordb_bm25;
        disk -> barrel_vectordb_bm25_disk
    end,
    K = maps:get(k, Opts, 10),
    case maps:find(filter, Opts) of
        error -> {ok, Mod:search(Index, Query, K)};
        {ok, Filter} ->
            try {ok, scoped_bm25(Backend, Index, Query, K, Filter, State)}
            catch throw:{scope_error, Reason} -> {error, Reason} end
    end.

%% BM25 ranks exactly, so the first K eligible matches in score order are
%% the scoped top K. The memory index scores every document anyway: rank
%% them all once and read metadata only until K pass. The disk index
%% widens its top-k like a scoped vector search, then scores within the
%% scope.
scoped_bm25(memory, Index, Query, K, Filter, State) ->
    #{total_docs := N} = barrel_vectordb_bm25:stats(Index),
    {Picked, _} = pick_eligible(barrel_vectordb_bm25:search(Index, Query, max(N, 1)),
                                K, Filter, #{}, State),
    Picked;
scoped_bm25(disk, Index, Query, K, Filter, State) ->
    #{total_docs := N} = barrel_vectordb_bm25_disk:stats(Index),
    Rank = fun(Ask) -> barrel_vectordb_bm25_disk:search(Index, Query, Ask) end,
    %% fewer hits than asked means every match was ranked
    Complete = fun(Hits, Ask) -> length(Hits) < Ask end,
    case scoped_rank(Rank, Complete, K, widen_cap(K, N), Filter, State) of
        {ok, Picked} ->
            Picked;
        widen_exhausted ->
            barrel_vectordb_bm25_disk:search(Index, Query, K,
                                             fun(Id) -> eligible(Id, Filter, State) end)
    end.

%% Hybrid search combining BM25 and vector results
do_search_hybrid(#state{bm25_index = undefined}, _Query, _Opts, _State) ->
    {error, bm25_not_enabled};
do_search_hybrid(#state{} = State, Query, Opts, Vector) ->
    K = maps:get(k, Opts, 10),
    BranchOpts = Opts#{k => K * 2, include_text => false, include_metadata => false},
    case do_search_bm25(State, Query, BranchOpts) of
        {ok, BM25Results} ->
            case do_search(Vector, BranchOpts, State) of
                {ok, VectorResults} ->
                    fuse_results(BM25Results, VectorResults, K, Opts, State);
                {scan, Job} ->
                    %% fuse in the scan process, with the BM25 branch
                    %% already ranked here
                    {scan, Job#{then := fun({ok, VectorResults}, Ctx) ->
                                                fuse_results(BM25Results, VectorResults,
                                                             K, Opts, Ctx);
                                           (Error, _Ctx) ->
                                                Error
                                        end}};
                Error -> Error
            end;
        Error -> Error
    end.

fuse_results(BM25Results, VectorResults, K, Opts, State) ->
    BM25Weight = maps:get(bm25_weight, Opts, 0.5),
    VectorWeight = maps:get(vector_weight, Opts, 0.5),
    Fusion = maps:get(fusion, Opts, rrf),
    RRFk = maps:get(rrf_k, Opts, 60),  %% Configurable RRF constant

    %% Merge results using RRF or linear combination
    Merged = case Fusion of
        rrf ->
            rrf_merge(BM25Results, VectorResults, K, BM25Weight, VectorWeight, RRFk);
        linear ->
            linear_merge(BM25Results, VectorResults, K, BM25Weight, VectorWeight)
    end,

    %% Attach text/metadata to the fused top-K (one batch fetch)
    {ok, hydrate_hybrid_results(Merged, Opts, State)}.

%% @private Attach text/metadata to fused {Id, Score} pairs, honoring
%% include_text / include_metadata (both default true). Mirrors the
%% vector-search result semantics: a missing metadata row means empty
%% metadata (index-only entries), missing text is omitted.
hydrate_hybrid_results([], _Opts, _State) ->
    [];
hydrate_hybrid_results(Pairs, Opts, #state{db = Db, cf_metadata = CfM,
                                           cf_text = CfT, docstore = Docstore,
                                           read_opts = ReadOpts}) ->
    IncludeText = maps:get(include_text, Opts, true),
    IncludeMeta = maps:get(include_metadata, Opts, true),
    case IncludeText orelse IncludeMeta of
        false ->
            [#{key => Id, score => Score} || {Id, Score} <- Pairs];
        true ->
            Ids = [Id || {Id, _} <- Pairs],
            {MetaResults, TextResults} =
                docstore_search_fetch(Docstore, Db, CfM, CfT, Ids,
                                      IncludeMeta, IncludeText, ReadOpts),
            lists:map(
                fun({{Id, Score}, MetaRes, TextRes}) ->
                    R0 = #{key => Id, score => Score},
                    R1 = case {IncludeMeta, MetaRes} of
                        {true, {ok, MetaBin}} -> R0#{metadata => binary_to_term(MetaBin)};
                        {true, not_found} -> R0#{metadata => #{}};
                        _ -> R0
                    end,
                    case {IncludeText, TextRes} of
                        {true, {ok, TextBin}} -> R1#{text => TextBin};
                        _ -> R1
                    end
                end,
                lists:zip3(Pairs, MetaResults, TextResults))
    end.

%% Reciprocal Rank Fusion
%% RRFk is the ranking constant (default 60, higher values = less emphasis on top ranks)
rrf_merge(BM25Results, VectorResults, K, BM25Weight, VectorWeight, RRFk) ->

    %% Build rank maps
    BM25Ranks = build_rank_map([Id || {Id, _} <- BM25Results]),
    VectorRanks = build_rank_map([maps:get(key, R) || R <- VectorResults]),

    %% Get all unique IDs
    AllIds = sets:to_list(sets:union(
        sets:from_list(maps:keys(BM25Ranks)),
        sets:from_list(maps:keys(VectorRanks))
    )),

    %% Compute RRF scores
    Scores = lists:map(fun(Id) ->
        BM25Rank = maps:get(Id, BM25Ranks, 1000),
        VectorRank = maps:get(Id, VectorRanks, 1000),
        BM25RRF = BM25Weight / (RRFk + BM25Rank),
        VectorRRF = VectorWeight / (RRFk + VectorRank),
        {Id, BM25RRF + VectorRRF}
    end, AllIds),

    %% Sort and take top K; hydration attaches text/metadata afterwards
    Sorted = lists:sort(fun({_, S1}, {_, S2}) -> S1 > S2 end, Scores),
    lists:sublist(Sorted, K).

%% Linear combination of scores
linear_merge(BM25Results, VectorResults, K, BM25Weight, VectorWeight) ->
    %% Normalize BM25 scores
    BM25Max = case BM25Results of
        [] -> 1.0;
        _ -> lists:max([S || {_, S} <- BM25Results])
    end,
    BM25Normalized = [{Id, S / max(BM25Max, 0.001)} || {Id, S} <- BM25Results],

    %% Get vector scores (already normalized 0-1)
    VectorScores = [{maps:get(key, R), maps:get(score, R)} || R <- VectorResults],

    %% Build score maps
    BM25Map = maps:from_list(BM25Normalized),
    VectorMap = maps:from_list(VectorScores),

    %% Get all unique IDs
    AllIds = sets:to_list(sets:union(
        sets:from_list(maps:keys(BM25Map)),
        sets:from_list(maps:keys(VectorMap))
    )),

    %% Compute combined scores
    Scores = lists:map(fun(Id) ->
        BM25Score = maps:get(Id, BM25Map, 0.0),
        VectorScore = maps:get(Id, VectorMap, 0.0),
        {Id, BM25Weight * BM25Score + VectorWeight * VectorScore}
    end, AllIds),

    %% Sort and take top K; hydration attaches text/metadata afterwards
    Sorted = lists:sort(fun({_, S1}, {_, S2}) -> S1 > S2 end, Scores),
    lists:sublist(Sorted, K).

%% Build rank map from ordered list
build_rank_map(Ids) ->
    {Map, _} = lists:foldl(fun(Id, {Acc, Rank}) ->
        {Acc#{Id => Rank}, Rank + 1}
    end, {#{}, 1}, Ids),
    Map.

%% Get BM25 info
do_bm25_info(#state{bm25_index = undefined}) ->
    {error, bm25_not_enabled};
do_bm25_info(#state{bm25_index = Index, bm25_backend = memory}) ->
    Stats = barrel_vectordb_bm25:stats(Index),
    {ok, Stats#{backend => memory}};
do_bm25_info(#state{bm25_index = Index, bm25_backend = disk}) ->
    Info = barrel_vectordb_bm25_disk:info(Index),
    {ok, Info#{backend => disk}}.

%% Compact BM25 index (disk backend only)
do_bm25_compact(#state{bm25_index = undefined}) ->
    {error, bm25_not_enabled};
do_bm25_compact(#state{bm25_backend = memory}) ->
    {error, memory_backend_no_compaction};
do_bm25_compact(#state{bm25_index = Index, bm25_backend = disk} = State) ->
    case barrel_vectordb_bm25_disk:compact(Index) of
        {ok, NewIndex} ->
            {ok, State#state{bm25_index = NewIndex}};
        {error, _} = Error ->
            Error
    end.
