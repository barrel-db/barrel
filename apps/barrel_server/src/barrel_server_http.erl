%%%-------------------------------------------------------------------
%%% @doc REST/JSON HTTP surface for the barrel edge database.
%%%
%%% One livery router served over HTTP/1.1 and HTTP/2. Every handler reads
%%% path bindings and the request body, calls the {@link barrel} module through
%%% {@link barrel_server_dbs}, and renders JSON. Documents, attachments,
%%% vectors, search, and the changes feed (JSON or SSE) are exposed.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_server_http).

%% Query route bounds: row cap (max_rows) and deadline ceiling.
-define(MAX_QUERY_ROWS, 1000).
-define(MAX_QUERY_DEADLINE_MS, 300000).

%% Service start (supervised child)
-export([start_link/0]).

%% Route handlers (invoked by the livery router as Module:Function/1)
-export([
    root/1,
    health/1, ready/1,
    create_db/1,
    db_info/1,
    drop_db/1,
    timeline_info/1,
    timeline_branch/1,
    timeline_merge/1,
    put_doc/1,
    history/1,
    doc_versions/1,
    version_body/1,
    get_doc/1,
    delete_doc/1,
    bulk_docs/1,
    bulk_get/1,
    find/1,
    query/1,
    changes/1,
    put_att/1,
    get_att/1,
    delete_att/1,
    vector_add/1,
    search_vector/1,
    search_bm25/1,
    search_hybrid/1
]).

%% Shared request/response plumbing and JSON shaping for the other
%% handler modules (barrel_server_spaces, MCP tools).
-export([
    json_resp/2,
    error_resp/1,
    with_json/2,
    read_json/1,
    param/2,
    jsonable/1,
    encode_db_info/1,
    merge_report/1,
    sanitize_change/1
]).

%%====================================================================
%% Service
%%====================================================================

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    %% Listener map (H1/H2/H3 + TLS/mTLS) from the app env; with no
    %% `listeners' key this is a single cleartext H1 on `http_port'.
    %% Request body ceiling (livery >= 0.5.1) rides in each listener; it
    %% must clear the largest attachment expected over _sync (JSON
    %% handlers stay bounded by livery_body:read_all's own 16 MiB cap).
    Router = livery_router:compile(routes()),
    Listeners = barrel_server_listeners:service_listeners(),
    livery:start_service(Listeners#{
        router => Router,
        middleware => middleware()
    }).

%% Auth runs after the access log so 401s get logged; CORS runs before
%% auth so unauthenticated preflights answer 204 and 401s still carry
%% CORS headers. Unconfigured env means the middleware is not installed
%% (open server, no CORS headers).
middleware() ->
    Base = [
        {livery_request_id, undefined},
        {livery_access_log, #{}}
    ],
    Cors = case barrel_server_cors:state_from_env() of
        undefined -> [];
        CorsState -> [{barrel_server_cors, CorsState}]
    end,
    Auth = case barrel_server_auth:state_from_env() of
        undefined -> [];
        AuthState -> [{barrel_server_auth, AuthState}]
    end,
    %% design state is protected in every mode, open servers included
    Base ++ Cors ++ Auth ++ [{barrel_server_design_guard, #{}}].

%% The standalone service serves every group (DB surface + agent layer +
%% MCP + `/' and `/health'). The grouped, embeddable table lives in
%% {@link barrel_server_api}, which host applications mount into their own
%% livery service.
routes() ->
    barrel_server_api:routes(#{groups => all}).

%%====================================================================
%% Meta handlers
%%====================================================================

root(_Req) ->
    livery_resp:text(200, <<"barrel edge database\n">>).

health(_Req) ->
    json_resp(200, #{status => <<"ok">>}).

%% Readiness: the processes that serve databases and replication run.
%% /health only says the listener answers.
ready(_Req) ->
    Checks = [{databases, barrel_dbs},
              {stores, barrel_db_sup},
              {replication, barrel_rep_tasks}],
    case [Name || {Name, Proc} <- Checks, whereis(Proc) =:= undefined] of
        [] -> json_resp(200, #{status => <<"ready">>});
        Down -> json_resp(503, #{status => <<"not_ready">>, failed => Down})
    end.

%%====================================================================
%% Database lifecycle
%%====================================================================

%% @doc `Body' is optional (an empty body is `#{}', not an error, same as
%% `with_json' everywhere else) -- a plain `PUT /db/:name' keeps behaving
%% exactly as before. `att_opts' picks a non-default attachment backend
%% (e.g. S3); see `att_opts_from_json/1'.
create_db(Req) ->
    Name = livery_req:binding(<<"db">>, Req),
    with_json(Req, fun(Body) ->
        case att_opts_from_json(maps:get(<<"att_opts">>, Body, undefined)) of
            {error, _} = Err ->
                error_resp(Err);
            {ok, undefined} ->
                do_create_db(Name, #{});
            {ok, AttOpts} ->
                %% barrel:open/2 (barrel_server_dbs:ensure/2's eventual
                %% callee) reads att_opts nested under `docdb', not at
                %% the top level -- see barrel.erl:open_plain/2.
                do_create_db(Name, #{docdb => #{att_opts => AttOpts}})
        end
    end).

do_create_db(Name, Opts) ->
    case barrel_server_dbs:ensure(Name, Opts) of
        {ok, _Db} -> json_resp(201, #{ok => true, db => Name});
        Err -> error_resp(Err)
    end.

%% @private `undefined' (no `att_opts' key at all) passes through
%% unchanged -- create_db keeps defaulting to the RocksDB backend.
%% `backend' is an explicit whitelist match, not a generic atom
%% conversion, so a bad value is a clean 400 rather than a crash. The `s3'
%% sub-map is NOT a hardcoded field whitelist: barrel_att_s3_store's own
%% contract is "everything except bucket/part_size passes straight to
%% livery_s3:new/1", so keys convert via binary_to_existing_atom/2 instead
%% -- every option livery_s3:new/1 or barrel_att_s3_store itself reads
%% (bucket, endpoint, region, access_key_id, secret_access_key,
%% session_token, part_size, ...) is already an atom that exists in the
%% compiled code, so this needs no maintained list and safely rejects
%% genuine garbage instead of minting new atoms.
att_opts_from_json(undefined) ->
    {ok, undefined};
att_opts_from_json(#{<<"backend">> := BackendBin} = Json) ->
    case backend_from_json(BackendBin) of
        {error, _} = Err ->
            Err;
        {ok, Backend} ->
            case ensure_backend_loaded(Backend) of
                {error, _} = Err -> Err;
                ok ->
                    case s3_opts_from_json(maps:get(<<"s3">>, Json, #{})) of
                        {error, _} = Err -> Err;
                        {ok, S3Opts} -> check_required_s3_opts(Backend, S3Opts)
                    end
            end
    end;
att_opts_from_json(_) ->
    {error, {bad_att_opts, missing_backend}}.

backend_from_json(<<"blob">>) -> {ok, blob};
backend_from_json(<<"s3">>) -> {ok, s3};
backend_from_json(Other) -> {error, {bad_att_opts, {unknown_backend, Other}}}.

%% @private `binary_to_existing_atom/2' in `s3_opts_from_json/1' only
%% accepts a key whose atom is already registered in the VM -- correct, so
%% a garbage key can never mint a new atom, but that registration happens
%% when `livery_s3'/`barrel_att_s3_store' are *loaded*, which only happens
%% on its own under the `s3'/`s3_server' profiles. A plain `server' build
%% (e.g. CI's `rebar3 as server ct') never loads either module by itself,
%% so every genuinely valid s3 option would otherwise be misreported as
%% `unknown_s3_option'. Force the load here instead of hoping something
%% else already did it, and report plainly when the backend truly isn't
%% part of this build.
ensure_backend_loaded(s3) ->
    case code:ensure_loaded(livery_s3) of
        {module, livery_s3} ->
            {module, barrel_att_s3_store} = code:ensure_loaded(barrel_att_s3_store),
            ok;
        {error, _} ->
            {error, {bad_att_opts, {backend_unavailable, s3}}}
    end;
ensure_backend_loaded(_) ->
    ok.

s3_opts_from_json(Json) when is_map(Json) ->
    try
        {ok, maps:fold(fun(K, V, Acc) ->
            Acc#{binary_to_existing_atom(K, utf8) => V}
        end, #{}, Json)}
    catch
        error:badarg -> {error, {bad_att_opts, {unknown_s3_option, redact_secrets(Json)}}}
    end;
s3_opts_from_json(_) ->
    {error, {bad_att_opts, s3_must_be_object}}.

%% @private `endpoint' has no default anywhere downstream (livery_s3:new/1
%% does a bare maps:get(endpoint, Opts), no fallback) -- catch a missing
%% one here with a clean 400 rather than let a raw {badkey, endpoint} term
%% reach a caller. `bucket' doesn't need the same treatment:
%% barrel_att_s3_store:open/2 already reports a clean {error,
%% missing_bucket} for it.
check_required_s3_opts(s3, S3Opts) ->
    case maps:is_key(endpoint, S3Opts) of
        true -> {ok, #{backend => s3, s3 => S3Opts}};
        false -> {error, {bad_att_opts, {missing_required_s3_option, endpoint}}}
    end;
check_required_s3_opts(Backend, S3Opts) ->
    {ok, #{backend => Backend, s3 => S3Opts}}.

%% @private The caller's own submitted `s3' map is echoed back in the
%% error (to name the offending key), but not their credentials -- an
%% error response body can land in access logs, browser history, or a
%% proxy's logs in ways the caller likely didn't intend, and even a
%% single misspelled key would otherwise echo the whole map back.
redact_secrets(Json) when is_map(Json) ->
    maps:map(fun
        (K, _V) when K =:= <<"secret_access_key">>;
                    K =:= <<"access_key_id">>;
                    K =:= <<"session_token">> ->
            <<"[redacted]">>;
        (_K, V) ->
            V
    end, Json).

db_info(Req) ->
    with_db(Req, fun(Db) ->
        case barrel:info(Db) of
            {ok, Info} -> json_resp(200, jsonable(encode_db_info(Info)));
            Err -> error_resp(Err)
        end
    end).

%% Render a db_info map for JSON. Three values do not survive the encoder
%% as they come out of barrel:info/1: HLC tuples, which jsonable/1 would
%% drop silently; `undefined', which encodes as the string "undefined"
%% rather than null; and db_path, a charlist, which encodes as an array
%% of integers.
encode_db_info(Map) ->
    maps:map(fun encode_db_info_value/2, Map).

encode_db_info_value(db_path, Path) when is_list(Path) ->
    unicode:characters_to_binary(Path);
encode_db_info_value(K, undefined)
        when K =:= fork_hlc; K =:= history_floor; K =:= att_floor ->
    null;
encode_db_info_value(K, V)
        when K =:= fork_hlc; K =:= history_floor; K =:= att_floor ->
    barrel:hlc_encode(V);
encode_db_info_value(_K, V) ->
    V.

drop_db(Req) ->
    Name = livery_req:binding(<<"db">>, Req),
    case param(<<"purge">>, Req) of
        <<"true">> ->
            case barrel_server_dbs:destroy(Name) of
                ok -> json_resp(200, #{ok => true, db => Name,
                                       purged => true});
                Err -> error_resp(Err)
            end;
        _ ->
            ok = barrel_server_dbs:close(Name),
            json_resp(200, #{ok => true, db => Name})
    end.

%%====================================================================
%% Timeline
%%====================================================================

timeline_info(Req) ->
    with_db(Req, fun(#{docdb := DbBin} = Db) ->
        case barrel:info(Db) of
            {ok, Info} ->
                Base = #{db => DbBin,
                         branches => barrel_docdb:list_branches(DbBin)},
                WithLineage = case Info of
                    #{parent := Parent, fork_hlc := ForkHlc} ->
                        Base#{parent => Parent,
                              fork_hlc => barrel:hlc_encode(ForkHlc)};
                    _ ->
                        Base
                end,
                json_resp(200, WithLineage);
            Err ->
                error_resp(Err)
        end
    end).

timeline_branch(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            case maps:get(<<"name">>, Body, undefined) of
                Name when is_binary(Name), Name =/= <<>> ->
                    case branch_at(Body) of
                        {ok, At} ->
                            do_timeline_branch(Db, Name, At);
                        error ->
                            json_resp(400, #{error => <<"bad_at">>})
                    end;
                _ ->
                    json_resp(400, #{error => <<"invalid_name">>})
            end
        end)
    end).

do_timeline_branch(#{docdb := ParentBin}, Name, At) ->
    case barrel_server_dbs:branch(ParentBin, Name, #{at => At}) of
        {ok, #{docdb := BranchBin} = Branch} ->
            {ok, Info} = barrel:info(Branch),
            json_resp(201, #{ok => true,
                             branch => BranchBin,
                             parent => ParentBin,
                             fork_hlc => barrel:hlc_encode(
                                 maps:get(fork_hlc, Info))});
        {error, invalid_name} ->
            json_resp(400, #{error => <<"invalid_name">>});
        {error, already_exists} ->
            json_resp(409, #{error => <<"already_exists">>});
        {error, cannot_branch_a_branch} ->
            json_resp(409, #{error => <<"cannot_branch_a_branch">>});
        {error, pitr_window_exceeded} ->
            json_resp(400, #{error => <<"pitr_window_exceeded">>});
        {error, {pitr_window_exceeded, DocId}} ->
            json_resp(400, #{error => <<"pitr_window_exceeded">>,
                             doc => DocId});
        Err ->
            error_resp(Err)
    end.

%% `at' is a changes cursor (the same encoding /db/:db/changes
%% returns); `at_time' is RFC3339. Absent both, fork at now.
branch_at(Body) ->
    case {maps:get(<<"at">>, Body, undefined),
          maps:get(<<"at_time">>, Body, undefined)} of
        {undefined, undefined} ->
            {ok, now};
        {Cursor, undefined} when is_binary(Cursor) ->
            try {ok, barrel:hlc_decode(Cursor)}
            catch _:_ -> error
            end;
        {undefined, Rfc3339} when is_binary(Rfc3339) ->
            try
                Ms = calendar:rfc3339_to_system_time(
                    binary_to_list(Rfc3339), [{unit, millisecond}]),
                {ok, barrel_hlc:from_wall_time(Ms)}
            catch _:_ -> error
            end;
        _ ->
            error
    end.

timeline_merge(Req) ->
    with_db(Req, fun(Db) ->
        case barrel:merge(Db) of
            {ok, Report} ->
                json_resp(200, jsonable(merge_report(Report)));
            {error, not_a_branch} ->
                json_resp(409, #{error => <<"not_a_branch">>});
            {error, parent_not_found} ->
                json_resp(404, #{error => <<"parent_not_found">>});
            Err ->
                error_resp(Err)
        end
    end).

merge_report(Report) ->
    R1 = case maps:get(last_merged, Report, undefined) of
        undefined -> Report;
        first -> Report#{last_merged => <<"first">>};
        Hlc -> Report#{last_merged => barrel:hlc_encode(Hlc)}
    end,
    case maps:get(att_sync, R1, undefined) of
        AttStats when is_map(AttStats) -> R1;
        Atom when is_atom(Atom) ->
            R1#{att_sync => atom_to_binary(Atom, utf8)};
        _ -> R1
    end.

%%====================================================================
%% Documents
%%====================================================================

put_doc(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            Id = livery_req:binding(<<"id">>, Req),
            Doc = Body#{<<"id">> => Id},
            case barrel:put_doc(Db, Doc, prov_opts(Req)) of
                {ok, Res} -> json_resp(201, jsonable(Res));
                Err -> error_resp(Err)
            end
        end)
    end).

get_doc(Req) ->
    with_db(Req, fun(Db) ->
        Id = livery_req:binding(<<"id">>, Req),
        case barrel:get_doc(Db, Id, maps:merge(embedding_opts_qs(Req),
                                               conflicts_opts_qs(Req))) of
            {ok, Doc} -> json_resp(200, encode_embedding_field(Doc));
            Err -> error_resp(Err)
        end
    end).

delete_doc(Req) ->
    with_db(Req, fun(Db) ->
        Id = livery_req:binding(<<"id">>, Req),
        case barrel:delete_doc(Db, Id, prov_opts(Req)) of
            {ok, Res} -> json_resp(200, jsonable(Res));
            Err -> error_resp(Err)
        end
    end).

bulk_docs(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            Docs = maps:get(<<"docs">>, Body, []),
            case guard_docs(Req, Docs) of
                ok -> bulk_put(Req, Db, Docs);
                {error, 403, Reason} -> barrel_server_design_guard:deny(Reason)
            end
        end)
    end).

%% Every id the body names goes through the design guard.
guard_docs(Req, Docs) ->
    Principal = barrel_server_design_guard:principal(Req),
    DbName = livery_req:binding(<<"db">>, Req),
    lists:foldl(fun(#{<<"id">> := Id}, ok) when is_binary(Id) ->
                        barrel_server_design_guard:check(Principal, DbName, {doc, Id}, write);
                   (_, Acc) -> Acc
                end, ok, Docs).

bulk_put(Req, Db, Docs) ->
            case barrel:put_docs(Db, Docs, prov_opts(Req)) of
                {error, _} = Err ->
                    error_resp(Err);
                Results ->
                    json_resp(201,
                              #{results => [batch_result(R) || R <- Results]})
            end.

%% Provenance from write headers (batch-wide for bulk writes);
%% validation happens in the writer and maps to 400 on failure.
prov_opts(Req) ->
    Prov = lists:foldl(
        fun({Header, Key}, Acc) ->
            case barrel_server_auth:header(Header, Req) of
                undefined -> Acc;
                Value -> Acc#{Key => Value}
            end
        end, #{},
        [{<<"x-barrel-actor">>, actor},
         {<<"x-barrel-session">>, session},
         {<<"x-barrel-source">>, source}]),
    case map_size(Prov) of
        0 -> #{};
        _ -> #{provenance => Prov}
    end.

%%====================================================================
%% Audit: retained history and per-document versions
%%====================================================================

history(Req) ->
    with_db(Req, fun(Db) ->
        try history_opts(Req) of
            Opts ->
                case barrel:history(Db, Opts) of
                    {ok, Entries} ->
                        json_resp(200, #{
                            history => [history_json(E) || E <- Entries]});
                    Err ->
                        error_resp(Err)
                end
        catch
            throw:Reason -> error_resp(Reason)
        end
    end).

history_opts(Req) ->
    Opts0 = case param(<<"since">>, Req) of
        undefined -> #{};
        Since -> #{from => decode_cursor(Since, bad_since)}
    end,
    Opts1 = case param(<<"until">>, Req) of
        undefined -> Opts0;
        Until -> Opts0#{to => decode_cursor(Until, bad_until)}
    end,
    Opts2 = case param(<<"limit">>, Req) of
        undefined -> Opts1;
        Limit ->
            try Opts1#{limit => binary_to_integer(Limit)}
            catch error:badarg -> throw(bad_limit)
            end
    end,
    case param(<<"id">>, Req) of
        undefined -> Opts2;
        Id -> Opts2#{id => Id}
    end.

decode_cursor(Cursor, ErrorTag) ->
    try barrel:hlc_decode(Cursor)
    catch _:_ -> throw(ErrorTag)
    end.

history_json(#{hlc := Hlc, id := Id, version := Version,
               deleted := Deleted, cause := Cause} = Entry) ->
    Base = #{
        id => Id,
        rev => Version,
        deleted => Deleted,
        cause => atom_to_binary(Cause, utf8),
        hlc => barrel:hlc_encode(Hlc)
    },
    with_provenance_json(Entry, Base).

doc_versions(Req) ->
    with_db(Req, fun(Db) ->
        Id = livery_req:binding(<<"id">>, Req),
        case barrel:doc_versions(Db, Id) of
            {ok, Versions} ->
                json_resp(200, #{
                    id => Id,
                    versions => [version_json(V) || V <- Versions]});
            Err ->
                error_resp(Err)
        end
    end).

version_json(#{version := Version, status := Status,
               deleted := Deleted} = V) ->
    Base = #{
        rev => Version,
        status => atom_to_binary(Status, utf8),
        deleted => Deleted
    },
    with_provenance_json(V, Base).

with_provenance_json(#{provenance := Prov}, Base) ->
    Base#{provenance => maps:fold(
        fun(K, Value, Acc) -> Acc#{atom_to_binary(K, utf8) => Value} end,
        #{}, Prov)};
with_provenance_json(_Entry, Base) ->
    Base.

version_body(Req) ->
    with_db(Req, fun(Db) ->
        Id = livery_req:binding(<<"id">>, Req),
        Rev = livery_req:binding(<<"rev">>, Req),
        case barrel:version_body(Db, Id, Rev, embedding_opts_qs(Req)) of
            {ok, Body} -> json_resp(200, encode_embedding_field(Body));
            Err -> error_resp(Err)
        end
    end).

bulk_get(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            Ids = maps:get(<<"ids">>, Body, []),
            Results = barrel:get_docs(Db, Ids, embedding_opts_body(Body)),
            json_resp(200,
                      #{results => [batch_result(embed_result(R))
                                    || R <- Results]})
        end)
    end).

%% Body: `where' (conditions in the replication-filter wire form, e.g.
%% `["path", ["type"], "user"]'), `limit', `offset', `include_docs',
%% `id_prefix'. An invalid query is a 400, checked before the db runs it.
find(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            case find_input(Body) of
                {ok, Query, FindOpts} ->
                    case barrel:find(Db, Query, FindOpts) of
                        {ok, Rows, Meta} ->
                            json_resp(200, #{rows => Rows,
                                             meta => find_meta(Meta)});
                        Err -> error_resp(Err)
                    end;
                Err ->
                    error_resp(Err)
            end
        end)
    end).

%% Binary cursors (continuation, last_seq) ride as base64url.
find_meta(Meta) ->
    Out = #{has_more => maps:get(has_more, Meta, false)},
    Out1 = case maps:get(continuation, Meta, undefined) of
        Token when is_binary(Token) ->
            Out#{continuation => base64:encode(Token, #{mode => urlsafe})};
        _ ->
            Out
    end,
    observed(Meta, Out1).

%% The continuation a page returned comes back as base64url in the body,
%% next to the same query; it is an option of the run, not a query field.
find_input(#{<<"continuation">> := Token} = Body) when is_binary(Token) ->
    try base64:decode(Token, #{mode => urlsafe}) of
        Cont ->
            case find_spec(maps:remove(<<"continuation">>, Body)) of
                {ok, Query} -> {ok, Query, #{continuation => Cont}};
                Err -> Err
            end
    catch
        _:_ -> {error, {invalid_query, bad_continuation}}
    end;
find_input(Body) ->
    case find_spec(Body) of
        {ok, Query} -> {ok, Query, #{}};
        Err -> Err
    end.

find_spec(Body) when is_map(Body) ->
    try maps:fold(fun find_field/3, #{}, Body) of
        Spec ->
            case barrel_query:compile(Spec) of
                {ok, _Plan} -> {ok, Spec};
                {error, Reason} -> {error, {invalid_query, Reason}}
            end
    catch
        throw:{invalid_query, _} = Invalid -> {error, Invalid}
    end;
find_spec(Body) ->
    {error, {invalid_query, {not_an_object, Body}}}.

find_field(<<"where">>, Where, Spec) ->
    Wire = #{<<"query">> => #{<<"where">> => Where}},
    case barrel_rep_filter:from_wire(Wire) of
        {ok, #{query := #{where := Conds}}} -> Spec#{where => Conds};
        {error, {bad_filter, Reason}} -> throw({invalid_query, Reason})
    end;
find_field(<<"limit">>, N, Spec) when is_integer(N), N > 0 ->
    Spec#{limit => N};
find_field(<<"offset">>, N, Spec) when is_integer(N), N >= 0 ->
    Spec#{offset => N};
find_field(<<"include_docs">>, B, Spec) when is_boolean(B) ->
    Spec#{include_docs => B};
find_field(<<"id_prefix">>, P, Spec) when is_binary(P) ->
    Spec#{id_prefix => P};
find_field(Key, Value, _Spec) ->
    throw({invalid_query, {bad_field, Key, Value}}).

%%====================================================================
%% BQL query endpoint
%%
%% POST body: raw BQL text, or {"query","params","continuation",
%% "max_rows","deadline_ms"} as JSON. GET takes ?q= (for browser
%% EventSource) plus optional ?max_rows= and ?deadline_ms=. Plain
%% statements stream ndjson: one {"row":...} line per row, one final
%% {"meta":...} line carrying the observed version and the bound;
%% failures after the 200 is committed, a passed deadline included,
%% appear as an in-band {"error":...} line and no meta. SUBSCRIBE statements need the SSE accept and
%% stream row / ready / change / error events with a 30s ping.
%% stream_deferred picks the status after compile, so bad BQL is a
%% clean 400 before the first byte.
%%====================================================================

query(Req) ->
    livery_resp:stream_deferred(fun() -> query_decision(Req) end).

query_decision(Req) ->
    JsonHs = [{<<"content-type">>, <<"application/json">>}],
    case prepare_query(Req) of
        {error, Status, Body} ->
            {full, Status, JsonHs, Body};
        {ok, Db, Bql, #{subscribe := true} = QOpts} ->
            case wants_sse(Req) of
                true ->
                    {sse, 200, [],
                     fun(Emit) -> run_subscribe(Db, Bql, QOpts, Emit) end};
                false ->
                    {full, 400, JsonHs,
                     json:encode(#{error => <<"subscribe_requires_sse">>})}
            end;
        {ok, Db, Bql, QOpts} ->
            {ndjson, 200, [],
             fun(Emit) -> run_query(Db, Bql, QOpts, Emit) end}
    end.

%% Resolve the database, read the statement, and compile it once for
%% admission (the producers re-drive barrel with the raw text).
prepare_query(Req) ->
    Name = livery_req:binding(<<"db">>, Req),
    case barrel_server_dbs:open_existing(Name) of
        {ok, Db} ->
            case query_input(Req) of
                {ok, Bql, QOpts} ->
                    Params = maps:get(params, QOpts, #{}),
                    case barrel_bql:compile(Bql, #{params => Params}) of
                        {ok, #{subscribe := Subscribe} = Plan} ->
                            {ok, Db, Bql,
                             with_embedding_meta(
                               Db, Plan,
                               QOpts#{subscribe => Subscribe,
                                      row_bound =>
                                          barrel_bql_query:row_bound(Plan)})};
                        {error, BqlError} ->
                            {error, 400, bql_error_body(BqlError)}
                    end;
                {error, Reason} ->
                    {error, 400,
                     json:encode(#{error => err_bin(Reason)})}
            end;
        {error, invalid_name} ->
            {error, 400, json:encode(#{error => <<"invalid_name">>})};
        {error, db_not_found} ->
            {error, 404, json:encode(#{error => <<"db_not_found">>})};
        {error, Reason} ->
            {error, 500, json:encode(#{error => err_bin(Reason)})}
    end.

%% Vector results carry the embedding identity (fingerprint, distance,
%% dimensions) so a federating node can tell whether scores compare.
with_embedding_meta(Db, #{source := {table_fn, vector_top_k, _}}, QOpts) ->
    try barrel:embedder_info(Db) of
        {ok, Info} ->
            QOpts#{embedding_meta =>
                       maps:with([fingerprint, distance, dimensions], Info)}
    catch
        _:_ -> QOpts
    end;
with_embedding_meta(_Db, _Plan, QOpts) ->
    QOpts.

query_input(Req) ->
    case livery_req:method(Req) of
        <<"GET">> ->
            case param(<<"q">>, Req) of
                undefined -> {error, missing_query};
                <<>> -> {error, missing_query};
                Bql ->
                    bounds_input(
                        #{<<"max_rows">> => int_param(<<"max_rows">>, Req),
                          <<"deadline_ms">> =>
                              int_param(<<"deadline_ms">>, Req)},
                        Bql, #{})
            end;
        _ ->
            ContentType = case barrel_server_auth:header(<<"content-type">>,
                                                         Req) of
                undefined -> <<>>;
                CT -> CT
            end,
            IsJson = binary:match(ContentType, <<"application/json">>)
                     =/= nomatch,
            case {IsJson, read_body(Req)} of
                {_, {error, Reason}} -> {error, Reason};
                {_, {ok, <<>>}} -> {error, missing_query};
                {false, {ok, Bql}} -> {ok, Bql, #{}};
                {true, {ok, Bin}} -> json_query_input(Bin)
            end
    end.

json_query_input(Bin) ->
    try json:decode(Bin) of
        #{<<"query">> := Bql} = Body when is_binary(Bql) ->
            QOpts0 = case maps:get(<<"params">>, Body, undefined) of
                Params when is_map(Params) -> #{params => Params};
                _ -> #{}
            end,
            QOpts = case maps:get(<<"continuation">>, Body, undefined) of
                Token when is_binary(Token) ->
                    QOpts0#{continuation =>
                                base64:decode(Token, #{mode => urlsafe})};
                _ ->
                    QOpts0
            end,
            bounds_input(Body, Bql, QOpts);
        _ ->
            {error, missing_query}
    catch
        _:_ -> {error, bad_json}
    end.

%% Optional row cap (clamped to ?MAX_QUERY_ROWS) and deadline.
bounds_input(Body, Bql, QOpts0) ->
    case bound_opt(max_rows, maps:get(<<"max_rows">>, Body, undefined),
                   QOpts0) of
        {ok, QOpts1} ->
            case bound_opt(deadline_ms,
                           maps:get(<<"deadline_ms">>, Body, undefined),
                           QOpts1) of
                {ok, QOpts} -> {ok, Bql, QOpts};
                {error, _} = Err -> Err
            end;
        {error, _} = Err ->
            Err
    end.

bound_opt(_Key, undefined, QOpts) ->
    {ok, QOpts};
bound_opt(_Key, null, QOpts) ->
    {ok, QOpts};
bound_opt(max_rows, N, QOpts) when is_integer(N), N > 0 ->
    {ok, QOpts#{max_rows => min(N, ?MAX_QUERY_ROWS)}};
bound_opt(deadline_ms, N, QOpts) when is_integer(N), N > 0 ->
    {ok, QOpts#{deadline_ms => min(N, ?MAX_QUERY_DEADLINE_MS)}};
bound_opt(max_rows, _Bad, _QOpts) ->
    {error, invalid_max_rows};
bound_opt(deadline_ms, _Bad, _QOpts) ->
    {error, invalid_deadline_ms}.

int_param(Key, Req) ->
    case param(Key, Req) of
        undefined -> undefined;
        Bin ->
            try binary_to_integer(Bin)
            catch error:badarg -> Bin
            end
    end.

bql_error_body(BqlError) ->
    Base = #{error => <<"invalid_query">>,
             message => barrel_bql:format_error(BqlError)},
    WithLoc = case BqlError of
        {_, {Line, Column}, _} ->
            Base#{line => Line, column => Column};
        _ ->
            Base
    end,
    json:encode(WithLoc).

%% The fold stops at max_rows (one extra row proves more exist) or at the
%% deadline, checked per row and once more before the meta line. The
%% request's deadline is fixed here once: `deadline_ms' as an absolute
%% deadline passed to the fold, which bounds every page it reads and
%% every row it hands over; without one, a source's own default applies.
%% A row not written is handed back with `stop_before', so a
%% continuation resumes at it.
run_query(Db, Bql, QOpts, Emit) ->
    FoldOpts0 = maps:without([subscribe, max_rows, deadline_ms, row_bound,
                              embedding_meta], QOpts),
    MaxRows = maps:get(max_rows, QOpts, infinity),
    Deadline = deadline_at(maps:get(deadline_ms, QOpts, undefined)),
    FoldOpts = case Deadline of
        infinity -> FoldOpts0;
        _ -> FoldOpts0#{deadline => Deadline}
    end,
    Result = barrel:query_fold(Db, Bql, FoldOpts#{chunk_size => 100},
        fun(Row, N) ->
            case {past(Deadline), N >= MaxRows} of
                {true, _} -> {stop_before, {deadline, N}};
                {false, true} -> {stop_before, {max_rows, N}};
                {false, false} ->
                    case Emit(#{row => Row}) of
                        ok -> {ok, N + 1};
                        {error, _} -> {stop_before, {gone, N}}
                    end
            end
        end,
        0),
    case Result of
        {timeout, _N, Meta} ->
            _ = Emit(deadline_line(Meta)),
            ok;
        {ok, {deadline, _}, Meta} ->
            _ = Emit(deadline_line(Meta)),
            ok;
        {ok, {gone, _}, _Meta} ->
            ok;
        {ok, Stop, Meta} ->
            case past(Deadline) of
                true ->
                    _ = Emit(#{error => <<"deadline">>}),
                    ok;
                false ->
                    Bound = maps:get(row_bound, QOpts, undefined),
                    Out = with_embedding(query_meta(Meta, Stop, Bound),
                                         QOpts),
                    _ = Emit(#{meta => Out}),
                    ok
            end;
        {error, {timeout, Meta}} when is_map(Meta) ->
            %% a plan that cannot resume: no continuation
            _ = Emit(deadline_line(maps:remove(continuation, Meta))),
            ok;
        {error, Reason} ->
            _ = Emit(#{error => err_bin(Reason)}),
            ok
    end.

%% The deadline is reported in-band after the 200, with a continuation
%% when the read can resume.
deadline_line(#{continuation := C}) when is_binary(C) ->
    #{error => <<"deadline">>, continuation => base64:encode(C, #{mode => urlsafe})};
deadline_line(_Meta) ->
    #{error => <<"deadline">>}.

with_embedding(Out, #{embedding_meta := Emb}) when map_size(Emb) > 0 ->
    Out#{embedding => Emb};
with_embedding(Out, _QOpts) ->
    Out.

deadline_at(undefined) -> infinity;
deadline_at(Ms) -> erlang:monotonic_time(millisecond) + Ms.

past(infinity) -> false;
past(At) -> erlang:monotonic_time(millisecond) >= At.

%% `bound': limit_reached when the cap cut the stream, more rows exist, or
%% the statement's own LIMIT/k was filled; exhausted otherwise.
query_meta(Meta, {max_rows, N}, _Bound) ->
    Base = #{has_more => true, count => N, bound => <<"limit_reached">>},
    observed(Meta, case maps:get(continuation, Meta, undefined) of
                       C when is_binary(C) ->
                           Base#{continuation => base64:encode(C, #{mode => urlsafe})};
                       _ -> Base
                   end);
query_meta(Meta, N, Bound) ->
    HasMore = maps:get(has_more, Meta, false),
    Base = #{has_more => HasMore,
             bound => bound(HasMore, N, Bound)},
    Base1 = case maps:get(count, Meta, undefined) of
        undefined -> Base;
        Count -> Base#{count => Count}
    end,
    Base2 = case maps:get(continuation, Meta, undefined) of
        undefined ->
            Base1;
        Token ->
            Base1#{continuation =>
                       base64:encode(Token, #{mode => urlsafe})}
    end,
    observed(Meta, Base2).

bound(true, _N, _Bound) -> <<"limit_reached">>;
bound(false, N, Bound) when is_integer(Bound), N >= Bound ->
    <<"limit_reached">>;
bound(false, _N, _Bound) -> <<"exhausted">>.

observed(#{instance_id := Id, last_seq := Seq}, Out) when is_binary(Seq) ->
    Out#{instance_id => Id,
         last_seq => base64:encode(Seq, #{mode => urlsafe})};
observed(_Meta, Out) ->
    Out.

run_subscribe(Db, Bql, QOpts, Emit) ->
    SubOpts = maps:with([params], QOpts),
    case barrel:subscribe_query(Db, Bql, SubOpts) of
        {ok, #{ref := Ref} = Sub} ->
            subscribe_loop(Ref, Sub, Emit);
        {error, Reason} ->
            _ = Emit(#{event => <<"error">>,
                       data => json:encode(#{error => err_bin(Reason)})}),
            ok
    end.

subscribe_loop(Ref, Sub, Emit) ->
    receive
        {bql_rows, Ref, Rows} ->
            case emit_rows(Rows, Emit) of
                ok -> subscribe_loop(Ref, Sub, Emit);
                stop -> barrel:unsubscribe_query(Sub)
            end;
        {bql_ready, Ref, Meta} ->
            Ready = #{count => maps:get(count, Meta, 0)},
            case Emit(#{event => <<"ready">>, data => json:encode(Ready)}) of
                ok -> subscribe_loop(Ref, Sub, Emit);
                {error, _} -> barrel:unsubscribe_query(Sub)
            end;
        {bql_change, Ref, Change} ->
            case Emit(#{event => <<"change">>,
                        data => json:encode(change_event(Change))}) of
                ok -> subscribe_loop(Ref, Sub, Emit);
                {error, _} -> barrel:unsubscribe_query(Sub)
            end;
        {bql_error, Ref, Reason} ->
            _ = Emit(#{event => <<"error">>,
                       data => json:encode(#{error => err_bin(Reason)})}),
            ok
    after 30000 ->
        %% heartbeat: keeps proxies from idling the stream out and
        %% detects gone clients
        case Emit(#{event => <<"ping">>, data => <<"{}">>}) of
            ok -> subscribe_loop(Ref, Sub, Emit);
            {error, _} -> barrel:unsubscribe_query(Sub)
        end
    end.

emit_rows([], _Emit) ->
    ok;
emit_rows([Row | Rest], Emit) ->
    case Emit(#{event => <<"row">>, data => json:encode(Row)}) of
        ok -> emit_rows(Rest, Emit);
        {error, _} -> stop
    end.

change_event(#{action := Action, id := Id} = Change) ->
    Base = #{action => atom_to_binary(Action, utf8), id => Id},
    Base1 = case maps:get(rev, Change, undefined) of
        undefined -> Base;
        Rev -> Base#{rev => Rev}
    end,
    case maps:get(row, Change, undefined) of
        undefined -> Base1;
        Row -> Base1#{row => Row}
    end.

%%====================================================================
%% Changes feed
%%====================================================================

changes(Req) ->
    with_db(Req, fun(Db) ->
        Since = since_from_query(Req),
        case param(<<"feed">>, Req) of
            <<"continuous">> ->
                changes_continuous(Db, Since);
            _ ->
                changes_snapshot(Db, Since, wants_sse(Req))
        end
    end).

%% One-shot: fold the current window, then close (SSE or JSON).
changes_snapshot(Db, Since, Sse) ->
    {ok, Changes, Last} = barrel:changes(Db, Since),
    case Sse of
        true ->
            livery_resp:sse(200, fun(Emit) ->
                lists:foreach(
                    fun(C) ->
                        Emit(#{data => json:encode(sanitize_change(C))})
                    end, Changes),
                Emit(#{event => <<"last">>, data => barrel:hlc_encode(Last)}),
                ok
            end);
        false ->
            json_resp(200, #{
                changes => [sanitize_change(C) || C <- Changes],
                last => barrel:hlc_encode(Last)
            })
    end.

%% Continuous: hold an SSE stream open, driven by a push subscription.
%% Each change is a data line carrying its own hlc cursor; there is no
%% terminal "last" event. Reuses the query SUBSCRIBE pattern (ack for
%% backpressure, 30s ping heartbeat, stop on a dead client).
changes_continuous(Db, Since) ->
    livery_resp:sse(200, fun(Emit) ->
        case barrel:subscribe(Db, Since, #{mode => push, owner => self()}) of
            {ok, Stream} ->
                changes_loop(Stream, Emit);
            {error, Reason} ->
                _ = Emit(#{event => <<"error">>,
                          data => json:encode(#{error => err_bin(Reason)})}),
                ok
        end
    end).

changes_loop(Stream, Emit) ->
    receive
        {changes, ReqId, Changes} ->
            case emit_changes(Changes, Emit) of
                ok ->
                    ok = barrel:subscribe_ack(Stream, ReqId),
                    changes_loop(Stream, Emit);
                stop ->
                    barrel:subscribe_stop(Stream)
            end
    after 30000 ->
        case Emit(#{event => <<"ping">>, data => <<"{}">>}) of
            ok -> changes_loop(Stream, Emit);
            {error, _} -> barrel:subscribe_stop(Stream)
        end
    end.

emit_changes([], _Emit) ->
    ok;
emit_changes([C | Rest], Emit) ->
    case Emit(#{data => json:encode(sanitize_change(C))}) of
        ok -> emit_changes(Rest, Emit);
        {error, _} -> stop
    end.

%%====================================================================
%% Attachments
%%====================================================================

%% @doc `If-None-Match: *' / `If-Match: <etag>' opt into S3 conditional
%% writes (`create_only'/`expected_etag' -- see barrel_att_s3_store); a
%% backend that can't evaluate them (Garage) or doesn't understand them at
%% all (the default RocksDB backend) is handled by the callee, not here.
put_att(Req) ->
    with_db(Req, fun(Db) ->
        Id = livery_req:binding(<<"id">>, Req),
        Name = livery_req:binding(<<"name">>, Req),
        case att_write_opts(Req) of
            {error, _} = Err ->
                error_resp(Err);
            {ok, Opts} ->
                case read_body(Req) of
                    {ok, Data} ->
                        case barrel:put_attachment(Db, Id, Name, Data, Opts) of
                            {ok, Res} -> json_resp(201, jsonable(Res));
                            Err -> error_resp(Err)
                        end;
                    Err -> error_resp(Err)
                end
        end
    end).

att_write_opts(Req) ->
    case if_none_match_opt(Req) of
        {error, _} = Err ->
            Err;
        {ok, CreateOnlyOpts} ->
            %% if_match_opt/1 never fails (any If-Match value is a valid,
            %% if possibly non-matching, etag) -- unlike if_none_match_opt/1
            %% above, whose non-"*" values are rejected.
            {ok, ExpectedEtagOpts} = if_match_opt(Req),
            {ok, maps:merge(CreateOnlyOpts, ExpectedEtagOpts)}
    end.

%% `create_only' is a boolean in the Erlang API, not an etag -- only the
%% wildcard form of If-None-Match has an equivalent to translate.
if_none_match_opt(Req) ->
    case barrel_server_auth:header(<<"if-none-match">>, Req) of
        undefined -> {ok, #{}};
        <<"*">> -> {ok, #{create_only => true}};
        Other -> {error, {bad_if_none_match, Other}}
    end.

-spec if_match_opt(term()) -> {ok, map()}.
if_match_opt(Req) ->
    case barrel_server_auth:header(<<"if-match">>, Req) of
        undefined -> {ok, #{}};
        Etag -> {ok, #{expected_etag => unquote_etag(Etag)}}
    end.

%% HTTP etags are conventionally quoted ("abc123"); barrel_att_s3_store's
%% own etag values (e.g. from get_info) are already unquoted internally.
unquote_etag(<<$", Rest/binary>>) when byte_size(Rest) > 0 ->
    case binary:last(Rest) of
        $" -> binary:part(Rest, 0, byte_size(Rest) - 1);
        _ -> <<$", Rest/binary>>
    end;
unquote_etag(Etag) ->
    Etag.

get_att(Req) ->
    with_db(Req, fun(Db) ->
        Id = livery_req:binding(<<"id">>, Req),
        Name = livery_req:binding(<<"name">>, Req),
        case barrel:get_attachment(Db, Id, Name) of
            {ok, Data} ->
                CT = att_content_type(Db, Id, Name),
                livery_resp:new(200, [{<<"content-type">>, CT}], {full, Data});
            Err -> error_resp(Err)
        end
    end).

delete_att(Req) ->
    with_db(Req, fun(Db) ->
        Id = livery_req:binding(<<"id">>, Req),
        Name = livery_req:binding(<<"name">>, Req),
        case barrel:delete_attachment(Db, Id, Name) of
            ok -> json_resp(200, #{ok => true});
            Err -> error_resp(Err)
        end
    end).

%%====================================================================
%% Vectors and search
%%====================================================================

vector_add(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            Id = maps:get(<<"id">>, Body, undefined),
            Text = maps:get(<<"text">>, Body, <<>>),
            Meta = maps:get(<<"metadata">>, Body, #{}),
            Res = case maps:get(<<"vector">>, Body, undefined) of
                undefined -> barrel:vector_add(Db, Id, Text, Meta);
                Vector -> barrel:vector_add(Db, Id, Text, Meta, Vector)
            end,
            case Res of
                ok -> json_resp(201, #{ok => true, id => Id});
                Err -> error_resp(Err)
            end
        end)
    end).

search_vector(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            Vector = maps:get(<<"vector">>, Body, []),
            search_reply(barrel:search_vector(Db, Vector, search_opts(Body)))
        end)
    end).

search_bm25(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            Query = maps:get(<<"query">>, Body, <<>>),
            search_reply(barrel:search_bm25(Db, Query, search_opts(Body)))
        end)
    end).

search_hybrid(Req) ->
    with_db(Req, fun(Db) ->
        with_json(Req, fun(Body) ->
            Query = maps:get(<<"query">>, Body, <<>>),
            search_reply(barrel:search_hybrid(Db, Query, search_opts(Body)))
        end)
    end).

%%====================================================================
%% Internal
%%====================================================================

with_db(Req, Fun) ->
    Name = livery_req:binding(<<"db">>, Req),
    case barrel_server_dbs:open_existing(Name) of
        {ok, Db} -> Fun(Db);
        Err -> error_resp(Err)
    end.

with_json(Req, Fun) ->
    case read_json(Req) of
        {ok, Body} -> Fun(Body);
        Err -> error_resp(Err)
    end.

read_json(Req) ->
    case read_body(Req) of
        {ok, <<>>} -> {ok, #{}};
        {ok, Bin} ->
            try {ok, json:decode(Bin)}
            catch _:_ -> {error, bad_json}
            end;
        {error, _} = E -> E
    end.

read_body(Req) ->
    case livery_req:body(Req) of
        empty -> {ok, <<>>};
        {buffered, Io} -> {ok, iolist_to_binary(Io)};
        {stream, Reader} ->
            case livery_body:read_all(Reader) of
                {ok, Bin, _R2} -> {ok, Bin};
                {error, Reason, _R2} -> {error, Reason}
            end
    end.

%% @private Render one batch element ({ok, Map} | {error, Reason}) as JSON.
batch_result({ok, Map}) when is_map(Map) -> jsonable(Map);
batch_result({error, Reason}) -> #{error => err_bin(Reason)}.

%% Vectors are opt-in reads. The reader returns _embedding as a float
%% list; the wire form is base64 of the float32 LE blob plus its dim.
embedding_opts_qs(Req) ->
    case param(<<"include_embedding">>, Req) of
        undefined -> #{};
        <<"false">> -> #{};
        _ -> #{include_embedding => true}
    end.

%% ?conflicts=true adds _conflicts and _observed (hand _observed back on
%% the next write to resolve them).
conflicts_opts_qs(Req) ->
    case param(<<"conflicts">>, Req) of
        <<"true">> -> #{conflicts => true};
        _ -> #{}
    end.

embedding_opts_body(Body) ->
    case maps:get(<<"include_embedding">>, Body, false) of
        true -> #{include_embedding => true};
        <<"true">> -> #{include_embedding => true};
        _ -> #{}
    end.

embed_result({ok, Doc}) when is_map(Doc) -> {ok, encode_embedding_field(Doc)};
embed_result(Other) -> Other.

%% Re-encode the reader's float-list vector to the wire form, shared by
%% get_doc and bulk_get so the base64/dim shape lives in one place.
encode_embedding_field(#{<<"_embedding">> :=
                             #{<<"vector">> := Vec} = Emb} = Doc)
        when is_list(Vec) ->
    Doc#{<<"_embedding">> => Emb#{
        <<"vector">> => base64:encode(barrel_doc:encode_embedding(Vec)),
        <<"dim">> => length(Vec)}};
encode_embedding_field(Doc) ->
    Doc.

err_bin(Atom) when is_atom(Atom) -> atom_to_binary(Atom, utf8);
err_bin(Other) -> iolist_to_binary(io_lib:format("~p", [Other])).

-define(MAX_SEARCH_K, 10000).

search_opts(Body) ->
    %% Clamp k so a request cannot ask the backend to build an unbounded
    %% top-k result set.
    K0 = maps:get(<<"k">>, Body, 10),
    K = case is_integer(K0) andalso K0 > 0 of
        true -> min(K0, ?MAX_SEARCH_K);
        false -> 10
    end,
    #{k => K}.

search_reply({ok, Hits}) when is_list(Hits) ->
    json_resp(200, #{hits => [hit(H) || H <- Hits]});
search_reply(Err) ->
    error_resp(Err).

%% @private Normalise a search hit to a JSON-safe map. Vector hits are already
%% maps; BM25 hits are {Id, Score} tuples.
hit({Id, Score}) -> #{key => Id, score => Score};
hit(Map) when is_map(Map) -> jsonable(Map).

att_content_type(Db, Id, Name) ->
    case barrel:attachment_info(Db, Id, Name) of
        {ok, Info} ->
            maps:get(<<"content_type">>, Info,
                maps:get(content_type, Info, <<"application/octet-stream">>));
        _ ->
            <<"application/octet-stream">>
    end.

%% @private Replace the HLC timestamp in a change with a JSON-safe cursor.
sanitize_change(Change) when is_map(Change) ->
    case maps:find(hlc, Change) of
        {ok, Hlc} -> Change#{hlc => barrel:hlc_encode(Hlc)};
        error -> Change
    end.

since_from_query(Req) ->
    case param(<<"since">>, Req) of
        undefined -> first;
        <<"first">> -> first;
        <<>> -> first;
        Cursor ->
            try barrel:hlc_decode(Cursor)
            catch _:_ -> first
            end
    end.

wants_sse(Req) ->
    Accept = livery_req:header(<<"accept">>, Req, <<>>),
    case binary:match(Accept, <<"text/event-stream">>) of
        nomatch -> param(<<"feed">>, Req) =:= <<"sse">>;
        _ -> true
    end.

param(Key, Req) ->
    find_param(Key, uri_string:dissect_query(to_bin(livery_req:query(Req)))).

find_param(_Key, []) -> undefined;
find_param(Key, [{K, V} | T]) ->
    case to_bin(K) of
        Key -> to_bin(V);
        _ -> find_param(Key, T)
    end.

to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> iolist_to_binary(L);
to_bin(true) -> <<>>.

json_resp(Status, Term) ->
    livery_resp:json(Status, json:encode(Term)).

error_resp({error, Reason}) -> error_resp(Reason);
error_resp(not_found) -> json_resp(404, #{error => <<"not_found">>});
error_resp(db_not_found) -> json_resp(404, #{error => <<"db_not_found">>});
error_resp(invalid_name) -> json_resp(400, #{error => <<"invalid_name">>});
error_resp(invalid_db_name) -> json_resp(400, #{error => <<"invalid_name">>});
error_resp(bad_json) -> json_resp(400, #{error => <<"bad_json">>});
error_resp({invalid_provenance, _}) ->
    json_resp(400, #{error => <<"invalid_provenance">>});
error_resp({bad_att_opts, Reason}) ->
    json_resp(400, #{error => <<"bad_att_opts">>,
                     reason => iolist_to_binary(io_lib:format("~p", [Reason]))});
error_resp(conflict) -> json_resp(409, #{error => <<"conflict">>});
error_resp({conflict, CurrentInfo}) ->
    json_resp(409, jsonable(#{error => <<"conflict">>, current => CurrentInfo}));
%% The store can't evaluate If-Match/If-None-Match at all (Garage) -- not
%% a failed precondition (that's {conflict, _} above, 409: the store DID
%% evaluate it and it lost), a materially different, non-retryable-the-
%% same-way condition. Already fast at the backend level (conditional
%% write support is probed once at open/2 and cached; no S3 call is
%% attempted here), so nothing extra to do on the HTTP side either.
error_resp(conditional_writes_unsupported) ->
    json_resp(501, #{error => <<"conditional_writes_unsupported">>});
%% The database uses the `none' attachment backend (internal dbs).
error_resp(attachments_disabled) ->
    json_resp(501, #{error => <<"attachments_disabled">>});
error_resp({bad_if_none_match, _}) ->
    json_resp(400, #{error => <<"bad_if_none_match">>});
%% A freshly forked S3-backed branch: the local feed already knows this
%% attachment exists, but the background copy sweep hasn't reached it yet
%% (see barrel_att_s3_store's "Branching" moduledoc section). Transient,
%% not a server error -- retry shortly.
error_resp({att_sync_pending, _}) -> json_resp(503, #{error => <<"att_sync_pending">>});
error_resp(bad_since) -> json_resp(400, #{error => <<"bad_since">>});
error_resp(bad_until) -> json_resp(400, #{error => <<"bad_until">>});
error_resp(bad_limit) -> json_resp(400, #{error => <<"bad_limit">>});
%% Every user query that fails to compile is a client error.
error_resp({invalid_query, Reason}) ->
    json_resp(400, #{error => <<"invalid_query">>,
                     reason => iolist_to_binary(
                                 io_lib:format("~p", [Reason]))});
error_resp(Reason) ->
    json_resp(500, #{error => iolist_to_binary(io_lib:format("~p", [Reason]))}).

%% @private Best-effort coercion of a result map to a JSON-encodable shape:
%% drop pairs whose value cannot be encoded (e.g. pids, refs, tuples).
jsonable(Map) when is_map(Map) ->
    maps:filter(fun(_K, V) -> is_jsonable(V) end, Map);
jsonable(Other) ->
    Other.

is_jsonable(V) when is_binary(V); is_number(V); is_boolean(V); is_atom(V) -> true;
is_jsonable(V) when is_list(V) -> lists:all(fun is_jsonable/1, V);
is_jsonable(V) when is_map(V) ->
    lists:all(fun is_jsonable/1, maps:values(V));
is_jsonable(_) -> false.
