%%%-------------------------------------------------------------------
%%% @doc HTTP routes for barrel_design: install, read and manage the
%%% designs of a database, and read its views.
%%%
%%% The routes are always mounted; when barrel_design is not running they
%%% answer 501 `designs_unavailable'. barrel_design is called through a
%%% module held in a variable, so barrel_server builds without it.
%%%
%%% Installing executable modules is an operator act: a design that runs
%%% any Wasm module needs a global principal (global bearer, signed
%%% request or mTLS). A capability token with `admin' may install
%%% native-only designs, uninstall and rebuild; `designs =>
%%% #{wasm_installers => db_admins}' lets it install Wasm too, which runs
%%% its code in this node. On a server without auth, the management
%%% routes answer 403 `auth_required' unless `designs =>
%%% #{allow_unauthenticated_management => true}'.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_server_design).

-export([routes/0, body_cap/2]).
-export([list/1, published/1, get_design/1, put_design/1, delete_design/1,
         query/1, refresh/1, status/1, rebuild/1]).

-define(DEFAULT_MAX_INSTALL_BODY, 25165824).

routes() ->
    [
        {<<"GET">>,    <<"/db/:db/_design">>,                               {?MODULE, list}},
        {<<"GET">>,    <<"/db/:db/_design/_published">>,                    {?MODULE, published}},
        {<<"GET">>,    <<"/db/:db/_design/:name">>,                         {?MODULE, get_design}},
        {<<"PUT">>,    <<"/db/:db/_design/:name">>,                         {?MODULE, put_design}},
        {<<"DELETE">>, <<"/db/:db/_design/:name">>,                         {?MODULE, delete_design}},
        {<<"GET">>,    <<"/db/:db/_design/:name/_view/:view">>,             {?MODULE, query}},
        {<<"POST">>,   <<"/db/:db/_design/:name/_view/:view/_refresh">>,    {?MODULE, refresh}},
        {<<"GET">>,    <<"/db/:db/_design/:name/_view/:view/_status">>,     {?MODULE, status}},
        {<<"POST">>,   <<"/db/:db/_design/:name/_view/:view/_rebuild">>,    {?MODULE, rebuild}}
    ].

%% @doc The body cap of a route: the install route has its own, so a
%% design upload is bounded long before the listener's limit.
-spec body_cap(binary(), binary()) -> pos_integer() | default.
body_cap(<<"PUT">>, Path) ->
    case binary:split(Path, <<"/">>, [global]) of
        [<<>>, <<"db">>, _Db, <<"_design">>, _Name] -> max_install_body();
        _ -> default
    end;
body_cap(_Method, _Path) ->
    default.

max_install_body() ->
    maps:get(max_install_body, application:get_env(barrel_server, designs, #{}),
             ?DEFAULT_MAX_INSTALL_BODY).

%%====================================================================
%% Designs
%%====================================================================

list(Req) ->
    with_design_db(Req, fun(Api, Db) ->
        case Api:list(Db) of
            {ok, Designs} ->
                json(200, #{designs => maps:map(fun(_, D) -> summary(D) end, Designs)});
            Error -> error_resp(Error)
        end
    end).

published(Req) ->
    with_design_db(Req, fun(Api, Db) ->
        case Api:published(Db) of
            {ok, Report} -> json(200, #{published => jsonable(Report)});
            Error -> error_resp(Error)
        end
    end).

get_design(Req) ->
    with_design_db(Req, fun(Api, Db) ->
        Name = livery_req:binding(<<"name">>, Req),
        case Api:list(Db) of
            {ok, #{Name := Design}} -> json(200, barrel_design_manifest_json(Design));
            {ok, _} -> json(404, #{error => <<"not_found">>});
            Error -> error_resp(Error)
        end
    end).

put_design(Req) ->
    with_design_db(Req, fun(Api, Db) ->
        management(Req, fun() ->
            case install_body(Req) of
                {ok, Design, Modules, Publish} ->
                    case wasm_allowed(Req, Design) of
                        true ->
                            Opts = #{publish => Publish},
                            case Api:install(Db, Design, Modules, Opts) of
                                {ok, Reply} -> json(200, jsonable(Reply));
                                Error -> error_resp(Error)
                            end;
                        false ->
                            json(403, #{error => <<"wasm_install_not_allowed">>})
                    end;
                {error, too_large} ->
                    json(413, #{error => <<"too_large">>});
                {error, Why} ->
                    json(400, #{error => <<"invalid_body">>, reason => reason(Why)})
            end
        end)
    end).

delete_design(Req) ->
    with_design_db(Req, fun(Api, Db) ->
        management(Req, fun() ->
            Name = livery_req:binding(<<"name">>, Req),
            Opts = case param(<<"withdraw">>, Req) of
                <<"true">> -> #{withdraw => true};
                _ -> #{}
            end,
            case Api:uninstall(Db, Name, Opts) of
                ok -> json(200, #{ok => true});
                Error -> error_resp(Error)
            end
        end)
    end).

%%====================================================================
%% Views
%%====================================================================

query(Req) ->
    with_view(Req, fun(Api, Db, View) ->
        case query_opts(Req) of
            {ok, Opts} ->
                case Api:query(Db, View, Opts) of
                    {ok, Rows, Meta} -> json(200, (meta(Meta))#{rows => Rows});
                    Error -> error_resp(Error)
                end;
            {error, Why} ->
                json(400, #{error => <<"invalid_parameter">>, reason => reason(Why)})
        end
    end).

refresh(Req) ->
    with_view(Req, fun(Api, Db, View) ->
        Opts = case int_param(<<"timeout_ms">>, Req) of
            {ok, T} -> #{timeout_ms => T};
            _ -> #{}
        end,
        case Api:refresh(Db, View, Opts) of
            {ok, Cp} -> json(200, #{checkpoint => checkpoint(Cp)});
            %% the same 503 bodies as a view read's freshness wait
            {error, {timeout, unknown}} -> error_resp({timeout, #{}});
            {error, {timeout, Reached}} -> error_resp({timeout, #{reached => Reached}});
            Error -> error_resp(Error)
        end
    end).

status(Req) ->
    with_view(Req, fun(Api, Db, View) ->
        case Api:status(Db, View) of
            {ok, S} -> json(200, jsonable(S#{checkpoint => checkpoint(maps:get(checkpoint, S))}));
            Error -> error_resp(Error)
        end
    end).

rebuild(Req) ->
    with_view(Req, fun(Api, Db, View) ->
        management(Req, fun() ->
            case Api:rebuild(Db, View) of
                {ok, Gen} -> json(200, #{generation => Gen});
                Error -> error_resp(Error)
            end
        end)
    end).

%%====================================================================
%% Internal
%%====================================================================

api() ->
    case whereis(barrel_design_sup) of
        undefined -> unavailable;
        _ -> barrel_design
    end.

with_design_db(Req, Fun) ->
    case api() of
        unavailable ->
            json(501, #{error => <<"designs_unavailable">>});
        Api ->
            Name = livery_req:binding(<<"db">>, Req),
            case barrel_server_dbs:open_existing(Name) of
                {ok, _} -> Fun(Api, Name);
                _ -> json(404, #{error => <<"db_not_found">>})
            end
    end.

with_view(Req, Fun) ->
    with_design_db(Req, fun(Api, Db) ->
        Fun(Api, Db, {livery_req:binding(<<"name">>, Req), livery_req:binding(<<"view">>, Req)})
    end).

%% Management on a server without auth only when allowed.
management(Req, Fun) ->
    case barrel_server_design_guard:principal(Req) of
        open ->
            case barrel_server_design_guard:allow_unauthenticated() of
                true -> Fun();
                false -> json(403, #{error => <<"auth_required">>})
            end;
        _ ->
            Fun()
    end.

%% Wasm runs in this node: global principals install it; database
%% admins only when the operator says so.
wasm_allowed(Req, Design) ->
    case {barrel_server_design_guard:principal(Req), runs_wasm(Design)} of
        {_, false} -> true;
        {{capability, _}, true} ->
            maps:get(wasm_installers, application:get_env(barrel_server, designs, #{}), global)
                =:= db_admins;
        {_, true} -> true
    end.

runs_wasm(Design) ->
    Views = maps:get(<<"views">>, Design, maps:get(views, Design, #{})),
    is_map(Views) andalso
        lists:any(fun(V) when is_map(V) ->
                          is_map(get(<<"map">>, map, V)) orelse is_map(get(<<"reduce">>, reduce, V));
                     (_) -> false
                  end, maps:values(Views)).

get(BinKey, AtomKey, M) ->
    maps:get(BinKey, M, maps:get(AtomKey, M, undefined)).

%% The install body: JSON `{design, modules: {hex: {wat: Text}}, publish}'
%% or the same in CBOR, where a module may also be a byte string.
install_body(Req) ->
    %% a declared size over the cap is refused before anything is read
    case declared_length(Req) of
        N when is_integer(N) ->
            case N > max_install_body() of
                true -> {error, too_large};
                false -> decode_install(Req)
            end;
        undefined ->
            decode_install(Req)
    end.

declared_length(Req) ->
    case livery_req:header(<<"content-length">>, Req, undefined) of
        undefined -> undefined;
        V -> try binary_to_integer(V) catch _:_ -> undefined end
    end.

decode_install(Req) ->
    case read_capped(Req, max_install_body()) of
        {ok, Bin} ->
            case barrel_server_codec:decode_body(barrel_server_codec:content_type(Req), Bin) of
                {ok, #{<<"design">> := Design} = Body} when is_map(Design) ->
                    case modules(maps:get(<<"modules">>, Body, #{})) of
                        {ok, Modules} -> {ok, Design, Modules, maps:get(<<"publish">>, Body, false) =:= true};
                        {error, _} = E -> E
                    end;
                {ok, _} -> {error, missing_design};
                {error, _} = E -> E
            end;
        {error, _} = E ->
            E
    end.

read_capped(Req, Max) ->
    case livery_req:body(Req) of
        empty -> {ok, <<>>};
        {buffered, Io} ->
            case iolist_size(Io) > Max of
                true -> {error, too_large};
                false -> {ok, iolist_to_binary(Io)}
            end;
        {stream, Reader} ->
            case livery_body:read_all(Reader, 30000, Max) of
                {ok, Bin, _} -> {ok, Bin};
                {error, {limit, _}, _} -> {error, too_large};
                {error, Reason, _} -> {error, Reason}
            end
    end.

modules(M) when is_map(M) ->
    try
        {ok, maps:fold(fun(Hex, Src, Acc) ->
                               D = binary:decode_hex(Hex),
                               byte_size(D) =:= 32 orelse throw(bad_digest),
                               Acc#{D => module_source(Src)}
                       end, #{}, M)}
    catch
        _:_ -> {error, bad_modules}
    end;
modules(_) ->
    {error, bad_modules}.

module_source(#{<<"wat">> := Text}) when is_binary(Text) -> {wat, Text};
module_source(Bytes) when is_binary(Bytes) -> Bytes.

query_opts(Req) ->
    try
        Opts = lists:foldl(fun(K, Acc) -> query_opt(K, param(K, Req), Acc) end, #{},
                           [<<"key">>, <<"start_key">>, <<"end_key">>, <<"key_prefix">>,
                            <<"inclusive_end">>, <<"limit">>, <<"reduce">>, <<"group_level">>,
                            <<"timeout_ms">>, <<"continuation">>, <<"wait_for">>]),
        {ok, Opts}
    catch
        throw:Why -> {error, Why}
    end.

query_opt(_K, undefined, Acc) -> Acc;
query_opt(K, V, Acc) when K =:= <<"key">>; K =:= <<"start_key">>; K =:= <<"end_key">>;
                          K =:= <<"key_prefix">> ->
    try Acc#{binary_to_existing_atom(K) => json:decode(V)}
    catch _:_ -> throw({bad_json, K})
    end;
query_opt(<<"inclusive_end">>, V, Acc) -> Acc#{inclusive_end => bool(V)};
query_opt(<<"reduce">>, V, Acc) -> Acc#{reduce => bool(V)};
query_opt(<<"limit">>, V, Acc) -> Acc#{limit => int(V)};
query_opt(<<"timeout_ms">>, V, Acc) -> Acc#{timeout_ms => int(V)};
query_opt(<<"group_level">>, <<"exact">>, Acc) -> Acc#{group_level => exact};
query_opt(<<"group_level">>, V, Acc) -> Acc#{group_level => int(V)};
query_opt(<<"continuation">>, V, Acc) ->
    try Acc#{continuation => base64:decode(V, #{mode => urlsafe, padding => false})}
    catch _:_ -> throw(bad_continuation)
    end;
query_opt(<<"wait_for">>, V, Acc) ->
    case binary:split(V, <<".">>) of
        [Inst, Seq] ->
            try Acc#{freshness => {wait_for, #{instance_id => Inst,
                                               last_seq => base64:decode(Seq, #{mode => urlsafe,
                                                                                 padding => false})}}}
            catch _:_ -> throw(bad_wait_for)
            end;
        _ -> throw(bad_wait_for)
    end.

bool(<<"true">>) -> true;
bool(<<"false">>) -> false;
bool(V) -> throw({bad_boolean, V}).

int(V) ->
    try binary_to_integer(V)
    catch _:_ -> throw({bad_integer, V})
    end.

int_param(K, Req) ->
    case param(K, Req) of
        undefined -> none;
        V -> try {ok, binary_to_integer(V)} catch _:_ -> none end
    end.

param(K, Req) ->
    barrel_server_http:param(K, Req).

meta(Meta) ->
    M0 = maps:with([generation, status], Meta),
    M1 = case Meta of
        #{checkpoint := Cp} -> M0#{checkpoint => checkpoint(Cp)};
        _ -> M0
    end,
    M2 = case Meta of
        #{continuation := C} -> M1#{continuation => b64(C)};
        _ -> M1
    end,
    case Meta of
        #{page_start := P} -> M2#{page_start => b64(P)};
        _ -> M2
    end.

checkpoint(#{instance_id := Inst, last_seq := Seq}) ->
    #{instance_id => Inst, last_seq => b64(Seq)};
checkpoint(Other) ->
    jsonable(Other).

b64(B) -> base64:encode(B, #{mode => urlsafe, padding => false}).

barrel_design_manifest_json(Design) ->
    Mod = barrel_design_manifest,
    Mod:to_json(Design).

summary(#{name := Name, version := V} = D) ->
    #{name => Name, version => V, views => maps:keys(maps:get(views, D, #{}))}.

%% Errors, mapped once.
error_resp({error, Reason}) -> error_resp(Reason);
error_resp({building, Cp}) -> json(503, #{error => <<"building">>, checkpoint => checkpoint(Cp)});
error_resp({timeout, #{} = T}) ->
    Base = #{error => <<"timeout">>},
    B1 = case T of #{reached := R} -> Base#{reached => checkpoint(R)}; _ -> Base end,
    B2 = case T of #{rows := Rows} -> B1#{rows => Rows}; _ -> B1 end,
    B3 = case T of #{continuation := C} -> B2#{continuation => b64(C)}; _ -> B2 end,
    json(503, B3);
error_resp({timeout, R}) -> json(503, #{error => <<"timeout">>, reached => jsonable(R)});
error_resp(stale_cursor) -> json(409, #{error => <<"stale_cursor">>});
error_resp({version_conflict, N, V}) -> json(409, #{error => <<"version_conflict">>, name => N, version => V});
error_resp({stale_version, N, V}) -> json(409, #{error => <<"stale_version">>, name => N, version => V});
error_resp({published_design, N}) -> json(409, #{error => <<"published_design">>, name => N});
error_resp(not_allowed_to_publish) -> json(409, #{error => <<"not_allowed_to_publish">>});
error_resp({unknown_view, D, V}) -> json(404, #{error => <<"unknown_view">>, design => D, view => V});
error_resp(not_found) -> json(404, #{error => <<"not_found">>});
error_resp(not_published) -> json(409, #{error => <<"not_published">>});
error_resp({input_too_large, What, Size, Max}) ->
    json(413, #{error => <<"too_large">>, what => What, size => Size, max => Max});
error_resp({digest_mismatch, D}) -> json(422, #{error => <<"digest_mismatch">>, module => hex(D)});
error_resp(invalid_continuation) -> json(400, #{error => <<"invalid_continuation">>});
error_resp(db_not_open) -> json(503, #{error => <<"db_not_open">>});
error_resp(Reason) -> json(400, #{error => <<"invalid">>, reason => reason(Reason)}).

reason(R) -> iolist_to_binary(io_lib:format("~0p", [R])).

hex(B) when is_binary(B) -> binary:encode_hex(B, lowercase);
hex(X) -> reason(X).

%% Reports and statuses as JSON: atoms stay, tuples become lists, a
%% binary that is not text becomes lowercase hex.
jsonable(M) when is_map(M) ->
    maps:fold(fun(K, V, Acc) -> Acc#{key(K) => jsonable(V)} end, #{}, M);
jsonable(L) when is_list(L) -> [jsonable(E) || E <- L];
jsonable(T) when is_tuple(T) -> [jsonable(E) || E <- tuple_to_list(T)];
jsonable(B) when is_binary(B) ->
    case unicode:characters_to_binary(B) of
        B -> B;
        _ -> hex(B)
    end;
jsonable(X) -> X.

key(K) when is_atom(K) -> K;
key(K) when is_binary(K) -> jsonable(K);
key(K) -> reason(K).

json(Status, Term) ->
    barrel_server_http:json_resp(Status, Term).
