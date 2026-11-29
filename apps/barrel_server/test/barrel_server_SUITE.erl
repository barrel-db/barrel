%%%-------------------------------------------------------------------
%%% @doc End-to-end tests for the barrel REST server.
%%%
%%% Boots barrel_server on an ephemeral port (discovered via
%%% livery:which_listeners/1) and drives the HTTP API with hackney: database
%%% lifecycle, documents, bulk endpoints, attachments, vector add + search, the
%%% changes feed (JSON and SSE), and error paths.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_server_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([t_design_routes_unavailable/1, t_open_server_design_guard/1]).
-export([t_db_names/1, t_missing_db/1, t_find_pages/1, t_ready/1, t_openapi_matches_routes/1, 
    t_db_lifecycle/1,
    t_doc_crud/1,
    t_bulk/1,
    t_attachment/1,
    t_vector_search/1,
    t_changes_json/1,
    t_changes_sse/1,
    t_changes_continuous/1,
    t_embedding/1,
    t_query_ndjson/1,
    t_query_get/1,
    t_query_params_json/1,
    t_query_parse_error/1,
    t_find_missing_where/1,
    t_find_bad_condition/1,
    t_find_valid/1,
    t_query_max_rows/1,
    t_query_meta_bound/1,
    t_query_deadline/1,
    t_query_bad_bounds/1,
    t_query_embedding_meta/1,
    t_query_subscribe_requires_sse/1,
    t_query_subscribe_sse/1,
    t_not_found/1,
    t_no_atom_leak/1,
    t_create_db_att_opts_validation/1,
    t_create_db_att_opts_missing_endpoint/1,
    t_create_db_att_opts_redacts_secrets/1,
    t_create_db_att_opts_blob_explicit/1,
    t_attachment_conditional_headers_unenforced_on_blob/1,
    t_attachment_bad_if_none_match/1,
    t_attachment_disabled_internal_db/1
]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-define(DB, "srvdb").

all() ->
    [t_db_lifecycle, t_doc_crud, t_bulk, t_attachment,
     t_vector_search, t_changes_json, t_changes_sse,
     t_changes_continuous, t_embedding,
     t_query_ndjson, t_query_get, t_query_params_json,
     t_query_parse_error, t_find_missing_where, t_find_bad_condition,
     t_find_valid, t_query_max_rows, t_query_meta_bound,
     t_query_deadline, t_query_bad_bounds, t_query_embedding_meta,
     t_query_subscribe_requires_sse,
     t_query_subscribe_sse, t_not_found, t_no_atom_leak,
     t_create_db_att_opts_validation, t_create_db_att_opts_missing_endpoint,
     t_create_db_att_opts_redacts_secrets, t_create_db_att_opts_blob_explicit,
     t_attachment_conditional_headers_unenforced_on_blob,
     t_attachment_bad_if_none_match,
     t_attachment_disabled_internal_db, t_db_names, t_missing_db, t_find_pages, t_ready,
     t_openapi_matches_routes, t_design_routes_unavailable, t_open_server_design_guard].

init_per_suite(Config) ->
    %% Load first, then override env (application:load resets to .app defaults).
    application:load(barrel_server),
    application:set_env(barrel_server, data_dir, ?config(priv_dir, Config)),
    application:set_env(barrel_server, http_port, 0),
    {ok, _} = application:ensure_all_started(barrel_server),
    {ok, _} = application:ensure_all_started(hackney),
    Port = discover_port(),
    Base = "http://127.0.0.1:" ++ integer_to_list(Port),
    %% Open the database used across cases.
    {201, _} = req(put, Base ++ "/db/" ++ ?DB, <<>>),
    [{base, Base} | Config].

end_per_suite(_Config) ->
    application:stop(barrel_server),
    ok.

discover_port() ->
    Children = supervisor:which_children(barrel_server_sup),
    {_, Pid, _, _} = lists:keyfind(barrel_server_http, 1, Children),
    Port = barrel_server_test:h1_port(Pid),
    Port.

%%====================================================================
%% Cases
%%====================================================================

t_db_lifecycle(Config) ->
    B = base(Config),
    {200, Info} = req(get, B ++ "/db/" ++ ?DB, <<>>),
    ?assert(is_map(Info)),
    %% db_path is a charlist on the Erlang side: it must render as a JSON
    %% string, not an array of character codes. An absent floor is null,
    %% not the string "undefined".
    #{<<"db_path">> := DbPath} = Info,
    ?assert(is_binary(DbPath)),
    ?assertEqual(null, maps:get(<<"att_floor">>, Info)),
    ?assertEqual(null, maps:get(<<"history_floor">>, Info)),
    %% A fresh db opens on demand and can be closed.
    {201, _} = req(put, B ++ "/db/tmpdb", <<>>),
    {200, #{<<"ok">> := true}} = req(delete, B ++ "/db/tmpdb", <<>>),
    ok.

%% A name the store refuses is a client error, and the system database
%% is not reachable over REST.
t_db_names(Config) ->
    B = base(Config),
    {400, #{<<"error">> := <<"invalid_name">>}} = req(put, B ++ "/db/MyDb", <<>>),
    {400, #{<<"error">> := <<"invalid_name">>}} =
        req(put, B ++ "/db/" ++ lists:duplicate(64, $a), <<>>),
    {400, #{<<"error">> := <<"invalid_name">>}} =
        req(get, B ++ "/db/_barrel_system", <<>>),
    ok.

%% Data routes need the database to exist: a typo answers 404 and does
%% not leave an empty database behind. PUT /db/:db creates it.
t_missing_db(Config) ->
    B = base(Config),
    Db = B ++ "/db/not_created",
    NotFound = {404, #{<<"error">> => <<"db_not_found">>}},
    ?assertEqual(NotFound, req_json(put, Db ++ "/doc/a", #{})),
    ?assertEqual(NotFound, req(get, Db ++ "/doc/a", <<>>)),
    ?assertEqual(NotFound, req(get, Db ++ "/changes", <<>>)),
    ?assertEqual(NotFound, req_json(post, Db ++ "/find",
                                    #{where => [[<<"path">>, [<<"a">>], 1]]})),
    ?assertEqual(NotFound, req_raw_post_json(Db ++ "/query", <<"SELECT * FROM not_created">>)),
    ?assertEqual(NotFound, req(get, Db, <<>>)),
    ?assertNot(lists:member(<<"not_created">>, barrel_server_dbs:list())),
    {201, _} = req(put, Db, <<>>),
    {201, _} = req_json(put, Db ++ "/doc/a", #{}),
    ok.

req_raw_post_json(Url, Bql) ->
    {S, Body} = req_raw_post(Url, [], Bql),
    {S, json:decode(Body)}.

%% A find page's continuation, sent back with the same query, returns
%% the next page; together the pages hold every match once.
t_find_pages(Config) ->
    B = base(Config),
    Ids = [<<"page", (integer_to_binary(I))/binary>> || I <- lists:seq(1, 5)],
    [{201, _} = req_json(put, url("/doc/" ++ binary_to_list(Id), B),
                         #{<<"kind">> => <<"paged">>}) || Id <- Ids],
    Query = #{where => [[<<"path">>, [<<"kind">>], <<"paged">>]], limit => 2},
    Got = find_all(url("/find", B), Query, []),
    ?assertEqual(lists:sort(Ids), lists:sort(Got)),
    ?assertMatch({400, #{<<"error">> := <<"invalid_query">>}},
                 req_json(post, url("/find", B), Query#{continuation => <<"%%">>})),
    ok.

find_all(Url, Query, Acc) ->
    {200, #{<<"rows">> := Rows, <<"meta">> := Meta}} = req_json(post, Url, Query),
    Acc1 = Acc ++ [maps:get(<<"id">>, R) || R <- Rows],
    case Meta of
        #{<<"has_more">> := true, <<"continuation">> := C} ->
            find_all(Url, Query#{continuation => C}, Acc1);
        _ ->
            Acc1
    end.

%% /ready answers 503 while a serving process is down, 200 otherwise.
t_ready(Config) ->
    B = base(Config),
    {200, #{<<"status">> := <<"ready">>}} = req(get, B ++ "/ready", <<>>),
    ok = supervisor:terminate_child(barrel_docdb_sup, barrel_rep_tasks),
    try
        ?assertEqual({503, #{<<"status">> => <<"not_ready">>,
                             <<"failed">> => [<<"replication">>]}},
                     req(get, B ++ "/ready", <<>>))
    after
        {ok, _} = supervisor:restart_child(barrel_docdb_sup, barrel_rep_tasks)
    end,
    {200, _} = req(get, B ++ "/ready", <<>>),
    ok.

%% priv/openapi.yaml lists every REST route the server serves, and only
%% those. The sync wire and /mcp are separate protocols, left out.
t_openapi_matches_routes(_Config) ->
    Served = lists:usort(
               [{M, re:replace(P, ":([a-z_]+)", "{\\1}", [global, {return, binary}])}
                || {M, P, _} <- barrel_server_api:routes(#{groups => all}),
                   binary:match(P, <<"/_sync/">>) =:= nomatch,
                   P =/= <<"/mcp">>]),
    File = filename:join(code:priv_dir(barrel_server), "openapi.yaml"),
    {ok, Yaml} = file:read_file(File),
    Documented = lists:usort(openapi_ops(binary:split(Yaml, <<"\n">>, [global]),
                                         undefined, false, [])),
    ?assertEqual({[], []}, {Served -- Documented, Documented -- Served}).

openapi_ops([], _Path, _In, Acc) -> Acc;
openapi_ops([<<"paths:">> | Rest], _Path, _In, Acc) ->
    openapi_ops(Rest, undefined, true, Acc);
openapi_ops([<<"components:">> | _], _Path, _In, Acc) -> Acc;
openapi_ops([Line | Rest], Path, true, Acc) ->
    case re:run(Line, "^  (/\\S*):\\s*$", [{capture, all_but_first, binary}]) of
        {match, [P]} ->
            openapi_ops(Rest, P, true, Acc);
        nomatch ->
            case re:run(Line, "^    (get|put|post|delete|patch):\\s*$",
                        [{capture, all_but_first, binary}]) of
                {match, [M]} when Path =/= undefined ->
                    openapi_ops(Rest, Path, true, [{string:uppercase(M), Path} | Acc]);
                _ ->
                    openapi_ops(Rest, Path, true, Acc)
            end
    end;
openapi_ops([_ | Rest], Path, In, Acc) ->
    openapi_ops(Rest, Path, In, Acc).

t_doc_crud(Config) ->
    B = base(Config),
    {201, _} = req_json(put, url("/doc/a", B), #{<<"title">> => <<"hello">>}),
    {200, Doc} = req(get, url("/doc/a", B), <<>>),
    ?assertEqual(<<"hello">>, maps:get(<<"title">>, Doc)),
    {200, _} = req(delete, url("/doc/a", B), <<>>),
    {404, _} = req(get, url("/doc/a", B), <<>>),
    ok.

t_bulk(Config) ->
    B = base(Config),
    {201, PutResp} = req_json(post, url("/_bulk_docs", B),
                              #{<<"docs">> => [#{<<"id">> => <<"x1">>},
                                               #{<<"id">> => <<"x2">>}]}),
    ?assertEqual(2, length(maps:get(<<"results">>, PutResp))),
    {200, GetResp} = req_json(post, url("/_bulk_get", B),
                              #{<<"ids">> => [<<"x1">>, <<"x2">>, <<"missing">>]}),
    Results = maps:get(<<"results">>, GetResp),
    ?assertEqual(3, length(Results)),
    %% Last one is the missing id, reported as an error element.
    ?assertMatch(#{<<"error">> := <<"not_found">>}, lists:last(Results)),
    ok.

t_attachment(Config) ->
    B = base(Config),
    {201, _} = req_json(put, url("/doc/att-doc", B), #{}),
    {201, _} = req(put, url("/doc/att-doc/att/f.bin", B), <<"raw-bytes">>),
    {200, Body} = req_raw(get, url("/doc/att-doc/att/f.bin", B)),
    ?assertEqual(<<"raw-bytes">>, Body),
    {200, _} = req(delete, url("/doc/att-doc/att/f.bin", B), <<>>),
    ok.

%% Internal dbs use the `none' attachment backend: a clean 501, not a 500.
%% A database opened without attachments (as the internal ones are)
%% answers 501 to an attachment write. The internal databases themselves
%% are not reachable over REST.
t_attachment_disabled_internal_db(Config) ->
    B = base(Config),
    ok = barrel_docdb:put_system_doc(<<"srv_test">>, #{<<"v">> => 1}),
    ?assertMatch({400, _}, req_json(put, B ++ "/db/_barrel_system/doc/x", #{})),
    {ok, _} = barrel_server_dbs:ensure(<<"no_att">>,
                                       #{docdb => #{att_opts => #{backend => none}}}),
    Db = B ++ "/db/no_att",
    {201, _} = req_json(put, Db ++ "/doc/att-doc", #{}),
    ?assertMatch({501, #{<<"error">> := <<"attachments_disabled">>}},
                 req(put, Db ++ "/doc/att-doc/att/f.bin", <<"raw-bytes">>)),
    ok.

t_vector_search(Config) ->
    B = base(Config),
    %% The server opens databases with the default 768-dim vector store.
    Vec = [0.1 || _ <- lists:seq(1, 768)],
    {201, _} = req_json(post, url("/vector", B),
                        #{<<"id">> => <<"vec-a">>, <<"text">> => <<"hello">>,
                          <<"vector">> => Vec}),
    {200, SR} = req_json(post, url("/search/vector", B),
                         #{<<"vector">> => Vec, <<"k">> => 5}),
    Hits = maps:get(<<"hits">>, SR),
    ?assert(lists:any(fun(H) -> maps:get(<<"key">>, H, undefined) =:= <<"vec-a">> end, Hits)),
    ok.

t_changes_json(Config) ->
    B = base(Config),
    {200, Ch} = req(get, url("/changes", B), <<>>),
    ?assert(is_list(maps:get(<<"changes">>, Ch))),
    ?assert(is_binary(maps:get(<<"last">>, Ch))),
    ok.

t_changes_sse(Config) ->
    B = base(Config),
    {200, Body} = req_raw_h(get, url("/changes", B),
                            [{<<"accept">>, <<"text/event-stream">>}]),
    ?assertNotEqual(nomatch, binary:match(Body, <<"data: ">>)),
    ?assertNotEqual(nomatch, binary:match(Body, <<"event: last">>)),
    ok.

t_changes_continuous(Config) ->
    B = base(Config),
    %% a fresh db so the stream content is controlled
    {201, _} = req(put, B ++ "/db/contdb", <<>>),
    Url = B ++ "/db/contdb/changes?feed=continuous",
    {ok, Client} = hackney:request(
        get, list_to_binary(Url),
        [{<<"accept">>, <<"text/event-stream">>}], <<>>, [async]),
    %% write a doc after subscribing; it arrives on the open stream as a
    %% data line carrying the id
    {201, _} = req_json(put, B ++ "/db/contdb/doc/c1",
                        #{<<"n">> => 1}),
    ok = wait_sse(Client, <<"\"id\":\"c1\"">>, <<>>),
    hackney:close(Client),
    ok.

t_embedding(Config) ->
    B = base(Config),
    Vec = [0.1, -0.2, 0.3, 0.4],
    {201, _} = req_json(put, url("/doc/emb1", B),
                        #{<<"kind">> => <<"note">>,
                          <<"_embedding">> => Vec}),
    %% off by default
    {200, Plain} = req(get, url("/doc/emb1", B), <<>>),
    ?assertNot(maps:is_key(<<"_embedding">>, Plain)),
    %% include_embedding=true returns base64 float32 + dim
    {200, WithEmb} = req(get, url("/doc/emb1?include_embedding=true", B), <<>>),
    #{<<"_embedding">> := #{<<"vector">> := B64, <<"dim">> := Dim,
                            <<"source">> := <<"client">>}} = WithEmb,
    ?assertEqual(4, Dim),
    ?assertEqual(Dim * 4, byte_size(base64:decode(B64))),
    %% same over _bulk_get
    {200, Bulk} = req_json(post, url("/_bulk_get", B),
                           #{<<"ids">> => [<<"emb1">>],
                             <<"include_embedding">> => true}),
    [#{<<"_embedding">> := #{<<"dim">> := 4}}] =
        maps:get(<<"results">>, Bulk),
    ok.

t_query_ndjson(Config) ->
    B = base(Config),
    {201, _} = req_json(put, url("/doc/q1", B),
                        #{<<"kind">> => <<"fruit">>, <<"name">> => <<"apple">>}),
    {201, _} = req_json(put, url("/doc/q2", B),
                        #{<<"kind">> => <<"fruit">>, <<"name">> => <<"pear">>}),
    {201, _} = req_json(put, url("/doc/q3", B),
                        #{<<"kind">> => <<"tool">>, <<"name">> => <<"hammer">>}),
    {200, Body} = req_raw_post(url("/query", B), [],
                               <<"SELECT name FROM db WHERE kind = 'fruit'">>),
    Lines = ndjson_lines(Body),
    {Rows, Metas} = lists:partition(
        fun(L) -> maps:is_key(<<"row">>, L) end, Lines),
    ?assertEqual(
        [<<"apple">>, <<"pear">>],
        lists:sort([maps:get(<<"name">>, maps:get(<<"row">>, R))
                    || R <- Rows])),
    %% exactly one trailing meta line
    [Meta] = Metas,
    ?assertEqual(false,
                 maps:get(<<"has_more">>, maps:get(<<"meta">>, Meta))),
    ok.

t_query_get(Config) ->
    B = base(Config),
    Q = uri_string:quote("SELECT * FROM db WHERE kind = 'tool'"),
    {200, Body} = req_raw(get, url("/query?q=" ++ Q, B)),
    [Row, _Meta] = ndjson_lines(Body),
    ?assertEqual(<<"q3">>,
                 maps:get(<<"id">>, maps:get(<<"row">>, Row))),
    ok.

t_query_params_json(Config) ->
    B = base(Config),
    {200, Body} = req_raw_post(url("/query", B),
        [{<<"content-type">>, <<"application/json">>}],
        json:encode(#{query => <<"SELECT * FROM db WHERE kind = $k">>,
                      params => #{k => <<"tool">>}})),
    [Row, _Meta] = ndjson_lines(Body),
    ?assertEqual(<<"q3">>,
                 maps:get(<<"id">>, maps:get(<<"row">>, Row))),
    ok.

t_query_parse_error(Config) ->
    B = base(Config),
    {400, Err} = req(post, url("/query", B), <<"SELECT FROM">>),
    ?assertEqual(<<"invalid_query">>, maps:get(<<"error">>, Err)),
    ?assert(is_integer(maps:get(<<"line">>, Err))),
    ?assert(is_integer(maps:get(<<"column">>, Err))),
    ?assert(is_binary(maps:get(<<"message">>, Err))),
    %% semantic errors 400 too
    {400, Err2} = req(post, url("/query", B),
                      <<"SELECT * FROM db WHERE _x = 1">>),
    ?assertEqual(<<"invalid_query">>, maps:get(<<"error">>, Err2)),
    ok.

%% An invalid /find query is a client error naming the problem.
t_find_missing_where(Config) ->
    B = base(Config),
    {400, Err} = req_json(post, url("/find", B), #{limit => 5}),
    ?assertEqual(<<"invalid_query">>, maps:get(<<"error">>, Err)),
    ?assertMatch({_, _}, binary:match(maps:get(<<"reason">>, Err),
                                      <<"missing_clause">>)),
    ok.

t_find_bad_condition(Config) ->
    B = base(Config),
    {400, Err} = req_json(post, url("/find", B),
                          #{where => [[<<"nope">>, [<<"type">>], 1]]}),
    ?assertEqual(<<"invalid_query">>, maps:get(<<"error">>, Err)),
    {400, Err2} = req_json(post, url("/find", B),
                           #{where => [[<<"regex">>, [<<"t">>], <<"(">>]]}),
    ?assertEqual(<<"invalid_query">>, maps:get(<<"error">>, Err2)),
    ok.

t_find_valid(Config) ->
    B = base(Config),
    {201, _} = req_json(put, url("/doc/find1", B),
                        #{<<"kind">> => <<"findme">>, <<"n">> => 1}),
    {201, _} = req_json(put, url("/doc/find2", B),
                        #{<<"kind">> => <<"other">>, <<"n">> => 2}),
    {200, #{<<"rows">> := Rows}} =
        req_json(post, url("/find", B),
                 #{where => [[<<"path">>, [<<"kind">>], <<"findme">>]]}),
    ?assertEqual(1, length(Rows)),
    ok.

t_query_subscribe_requires_sse(Config) ->
    B = base(Config),
    {400, Err} = req(post, url("/query", B),
                     <<"SELECT * FROM db WHERE kind = 'x' SUBSCRIBE">>),
    ?assertEqual(<<"subscribe_requires_sse">>, maps:get(<<"error">>, Err)),
    ok.

t_query_subscribe_sse(Config) ->
    B = base(Config),
    %% infinite stream: use hackney async and read frames as they come
    {ok, Client} = hackney:request(
        post, list_to_binary(url("/query", B)),
        [{<<"accept">>, <<"text/event-stream">>}],
        <<"SELECT * FROM db WHERE kind = 'live' SUBSCRIBE">>,
        [async]),
    ok = wait_sse(Client, <<"event: ready">>, <<>>),
    {201, _} = req_json(put, url("/doc/live1", B),
                        #{<<"kind">> => <<"live">>}),
    ok = wait_sse(Client, <<"\"action\":\"add\"">>, <<>>),
    hackney:close(Client),
    ok.

wait_sse(Client, Pattern, Acc) ->
    case binary:match(Acc, Pattern) of
        nomatch ->
            receive
                {hackney_response, Client, {status, 200, _}} ->
                    wait_sse(Client, Pattern, Acc);
                {hackney_response, Client, {headers, _}} ->
                    wait_sse(Client, Pattern, Acc);
                {hackney_response, Client, Bin} when is_binary(Bin) ->
                    wait_sse(Client, Pattern, <<Acc/binary, Bin/binary>>);
                {hackney_response, Client, done} ->
                    {error, stream_closed}
            after 5000 ->
                {error, {timeout_waiting_for, Pattern, Acc}}
            end;
        _ ->
            ok
    end.

t_not_found(Config) ->
    B = base(Config),
    {404, _} = req(get, url("/doc/does-not-exist", B), <<>>),
    ok.

%%====================================================================
%% Helpers (hackney)
%%====================================================================

%% B2: max_rows caps a streamable query; one more row proves has_more.
t_query_max_rows(Config) ->
    B = base(Config),
    Docs = [#{<<"id">> => <<"mr", (integer_to_binary(I))/binary>>,
              <<"kind">> => <<"mr">>} || I <- lists:seq(1, 8)],
    {201, _} = req_json(post, url("/_bulk_docs", B), #{<<"docs">> => Docs}),
    {200, Body} = req_raw_post(url("/query", B),
        [{<<"content-type">>, <<"application/json">>}],
        json:encode(#{query => <<"SELECT * FROM db WHERE kind = 'mr'">>,
                      max_rows => 5})),
    Lines = ndjson_lines(Body),
    {Rows, [#{<<"meta">> := Meta}]} = lists:partition(
        fun(L) -> maps:is_key(<<"row">>, L) end, Lines),
    ?assertEqual(5, length(Rows)),
    ?assertMatch(#{<<"has_more">> := true, <<"count">> := 5,
                   <<"bound">> := <<"limit_reached">>}, Meta),
    ?assertNot(maps:is_key(<<"continuation">>, Meta)),
    %% the observed version rides the meta line
    {ok, Db} = barrel_server_dbs:ensure(list_to_binary(?DB)),
    {ok, Id} = barrel_docdb:db_instance_id(maps:get(docdb, Db)),
    ?assertEqual(Id, maps:get(<<"instance_id">>, Meta)),
    ?assertEqual(12, byte_size(base64:decode(maps:get(<<"last_seq">>, Meta),
                                             #{mode => urlsafe}))),
    ok.

%% bound: limit_reached when the statement's LIMIT is filled, else
%% exhausted.
t_query_meta_bound(Config) ->
    B = base(Config),
    Q = fun(Bql) ->
            {200, Body} = req_raw_post(url("/query", B), [], Bql),
            [#{<<"meta">> := M}] = [L || L <- ndjson_lines(Body),
                                         maps:is_key(<<"meta">>, L)],
            maps:get(<<"bound">>, M)
        end,
    ?assertEqual(<<"limit_reached">>,
                 Q(<<"SELECT * FROM db WHERE kind = 'mr' LIMIT 3">>)),
    ?assertEqual(<<"exhausted">>,
                 Q(<<"SELECT * FROM db WHERE kind = 'mr' LIMIT 50">>)),
    ?assertEqual(<<"exhausted">>,
                 Q(<<"SELECT * FROM db WHERE kind = 'mr'">>)),
    ok.

%% A passed deadline ends the stream with an error line and no meta.
t_query_deadline(Config) ->
    B = base(Config),
    Docs = [#{<<"id">> => <<"dl", (integer_to_binary(I))/binary>>,
              <<"kind">> => <<"dl">>, <<"n">> => I}
            || I <- lists:seq(1, 600)],
    {201, _} = req_json(post, url("/_bulk_docs", B), #{<<"docs">> => Docs}),
    {200, Body} = req_raw_post(url("/query", B),
        [{<<"content-type">>, <<"application/json">>}],
        json:encode(#{query => <<"SELECT * FROM db WHERE kind = 'dl' "
                                 "ORDER BY n DESC LIMIT 600">>,
                      deadline_ms => 1})),
    Lines = ndjson_lines(Body),
    ?assertEqual(#{<<"error">> => <<"deadline">>}, lists:last(Lines)),
    ?assertEqual([], [L || L <- Lines, maps:is_key(<<"meta">>, L)]),
    ok.

t_query_bad_bounds(Config) ->
    B = base(Config),
    Post = fun(Map) ->
                   req_json(post, url("/query", B),
                            Map#{query => <<"SELECT * FROM db LIMIT 1">>})
           end,
    ?assertMatch({400, #{<<"error">> := <<"invalid_max_rows">>}},
                 Post(#{max_rows => 0})),
    ?assertMatch({400, #{<<"error">> := <<"invalid_deadline_ms">>}},
                 Post(#{deadline_ms => <<"soon">>})),
    ?assertMatch({400, #{<<"error">> := <<"invalid_max_rows">>}},
                 req(get, url("/query?q=SELECT%20*%20FROM%20db&max_rows=x",
                              B), <<>>)),
    ok.

%% B11: a vector_top_k answer names its embedding space in the meta line;
%% other statements do not. The embedder is mocked, never called.
t_query_embedding_meta(Config) ->
    B = base(Config),
    _ = try meck:unload(barrel_embed) catch _:_ -> ok end,
    meck:new(barrel_embed, [passthrough, no_link]),
    Vec = fun(T) -> H = erlang:phash2(T, 1000),
                    [H / 1000, (H rem 10) / 10, 0.5] end,
    meck:expect(barrel_embed, embed, fun(T, _) -> {ok, Vec(T)} end),
    meck:expect(barrel_embed, embed_batch,
                fun(Ts, _) -> {ok, [Vec(T) || T <- Ts]} end),
    try
        Db = <<"srv_emb_meta">>,
        {ok, _} = barrel_server_dbs:ensure(Db, #{
            vectordb => #{dimension => 3, bm25_backend => memory},
            embedding =>
            #{fields => [<<"t">>], mode => sync,
              embedder => {ollama, #{model => <<"nomic-embed-text">>}}}}),
        ok = barrel_dbs:pin(Db),
        Url = fun(P) -> B ++ "/db/srv_emb_meta" ++ P end,
        {201, _} = req_json(post, Url("/_bulk_docs"),
                            #{<<"docs">> => [#{<<"id">> => <<"e1">>,
                                               <<"t">> => <<"trace events">>},
                                             #{<<"id">> => <<"e2">>,
                                               <<"t">> => <<"release">>}]}),
        Meta = fun(Bql) ->
                   {200, Body} = req_raw_post(Url("/query"), [], Bql),
                   maps:get(<<"meta">>, lists:last(ndjson_lines(Body)))
               end,
        #{<<"embedding">> := #{<<"fingerprint">> := <<"sha256:", _/binary>>,
                               <<"distance">> := <<"cosine">>,
                               <<"dimensions">> := 3}} =
            Meta(<<"SELECT * FROM vector_top_k('trace', k => 2) AS v">>),
        ?assertNot(maps:is_key(<<"embedding">>,
                               Meta(<<"SELECT * FROM db LIMIT 1">>))),
        ok = barrel_dbs:unpin(Db)
    after
        meck:unload(barrel_embed)
    end.

base(Config) -> ?config(base, Config).

url(Path, Base) -> Base ++ "/db/" ++ ?DB ++ Path.

req(Method, Url, Body) ->
    decode(hackney:request(Method, list_to_binary(Url), [], Body, [with_body])).

req_json(Method, Url, Map) ->
    Headers = [{<<"content-type">>, <<"application/json">>}],
    decode(hackney:request(Method, list_to_binary(Url), Headers,
                           json:encode(Map), [with_body])).

req_raw(Method, Url) ->
    req_raw_h(Method, Url, []).

req_raw_post(Url, Headers, Body) ->
    {ok, S, _H, RespBody} = hackney:request(post, list_to_binary(Url),
                                            Headers, Body, [with_body]),
    {S, RespBody}.

ndjson_lines(Body) ->
    [json:decode(L)
     || L <- binary:split(Body, <<"\n">>, [global]), L =/= <<>>].

req_raw_h(Method, Url, Headers) ->
    {ok, S, _H, Body} = hackney:request(Method, list_to_binary(Url), Headers,
                                        <<>>, [with_body]),
    {S, Body}.

%% Like req/3, but with caller-supplied headers (e.g. If-Match/
%% If-None-Match) -- the response body is still JSON-decoded.
req_h(Method, Url, Headers, Body) ->
    decode(hackney:request(Method, list_to_binary(Url), Headers, Body, [with_body])).

decode({ok, S, _H, Body}) ->
    Decoded = case Body of
        <<>> -> #{};
        _ -> try json:decode(Body) catch _:_ -> Body end
    end,
    {S, Decoded};
decode(Other) ->
    error({http, Other}).

t_no_atom_leak(Config) ->
    B = base(Config),
    %% a dynamically named database opened through the server never
    %% becomes an atom anywhere in the open path
    Name = "leakprobe" ++ integer_to_list(erlang:unique_integer([positive])),
    {201, _} = req(put, B ++ "/db/" ++ Name, <<>>),
    {201, _} = req_json(put, B ++ "/db/" ++ Name ++ "/doc/a", #{<<"v">> => 1}),
    {200, #{<<"v">> := 1}} = req(get, B ++ "/db/" ++ Name ++ "/doc/a", <<>>),
    ?assertError(badarg,
                 binary_to_existing_atom(list_to_binary(Name), utf8)),
    {200, _} = req(delete, B ++ "/db/" ++ Name, <<>>),
    ok.

%%====================================================================
%% att_opts / conditional-write HTTP surface (no real S3 needed: these
%% either fail validation before any backend is touched, or exercise the
%% "blob" branch, which needs no bucket/credentials at all)
%%====================================================================

t_create_db_att_opts_validation(Config) ->
    B = base(Config),
    %% att_opts given but no backend key at all
    {400, Err1} = req_json(put, B ++ "/db/attoptsbad1",
                           #{<<"att_opts">> => #{}}),
    ?assertEqual(<<"bad_att_opts">>, maps:get(<<"error">>, Err1)),
    %% unknown backend value
    {400, Err2} = req_json(put, B ++ "/db/attoptsbad2",
                           #{<<"att_opts">> => #{<<"backend">> => <<"not-a-backend">>}}),
    ?assertEqual(<<"bad_att_opts">>, maps:get(<<"error">>, Err2)),
    %% s3 sub-map with a key that isn't a real livery_s3/barrel_att_s3
    %% option -- exercises the binary_to_existing_atom safety rejection
    {400, Err3} = req_json(put, B ++ "/db/attoptsbad3",
                           #{<<"att_opts">> => #{<<"backend">> => <<"s3">>,
                                                 <<"s3">> => #{<<"totally_bogus_option">> => <<"x">>}}}),
    ?assertEqual(<<"bad_att_opts">>, maps:get(<<"error">>, Err3)),
    %% malformed JSON body entirely -- still the pre-existing bad_json path
    {400, Err4} = req(put, B ++ "/db/attoptsbad4", <<"{not json">>),
    ?assertEqual(<<"bad_json">>, maps:get(<<"error">>, Err4)),
    ok.

%% endpoint has no default anywhere downstream (livery_s3:new/1 does a
%% bare maps:get(endpoint, Opts), no fallback) -- omitting it must be a
%% clean 400, not a raw {badkey, endpoint} term leaking through as a 500.
%% Under a plain `server' build (no `s3'/`s3_server' profile, e.g. CI's
%% `rebar3 as server ct') the s3 backend itself isn't compiled in, so the
%% honest answer is `backend_unavailable' rather than the endpoint check
%% -- both are still a clean 400 bad_att_opts, never unknown_s3_option or
%% a 500.
t_create_db_att_opts_missing_endpoint(Config) ->
    B = base(Config),
    {400, Err} = req_json(put, B ++ "/db/attoptsnoendpoint",
                          #{<<"att_opts">> => #{<<"backend">> => <<"s3">>,
                                                <<"s3">> => #{<<"bucket">> => <<"x">>,
                                                              <<"access_key_id">> => <<"a">>,
                                                              <<"secret_access_key">> => <<"b">>}}}),
    ?assertEqual(<<"bad_att_opts">>, maps:get(<<"error">>, Err)),
    Reason = maps:get(<<"reason">>, Err),
    Needle = case code:ensure_loaded(livery_s3) of
        {module, livery_s3} -> <<"endpoint">>;
        {error, _} -> <<"s3">>
    end,
    ?assertNotEqual(nomatch, binary:match(Reason, Needle)),
    ok.

%% An unknown s3 key echoes the submitted map back (to name the
%% offending key), but must not echo a submitted credential value along
%% with it -- that response body can land in access logs, browser
%% history, or a proxy's logs in ways the caller likely didn't intend.
t_create_db_att_opts_redacts_secrets(Config) ->
    B = base(Config),
    {400, Err} = req_json(put, B ++ "/db/attoptsredact",
                          #{<<"att_opts">> => #{<<"backend">> => <<"s3">>,
                                                <<"s3">> => #{<<"bucket">> => <<"x">>,
                                                              <<"endpoint">> => <<"http://x">>,
                                                              <<"access_key_id">> => <<"AKIASECRETID">>,
                                                              <<"secret_access_key">> => <<"topsecretvalue">>,
                                                              <<"totally_bogus_option">> => <<"y">>}}}),
    ?assertEqual(<<"bad_att_opts">>, maps:get(<<"error">>, Err)),
    Reason = maps:get(<<"reason">>, Err),
    ?assertEqual(nomatch, binary:match(Reason, <<"topsecretvalue">>)),
    ?assertEqual(nomatch, binary:match(Reason, <<"AKIASECRETID">>)),
    case code:ensure_loaded(livery_s3) of
        {module, livery_s3} ->
            %% the offending key name is still visible, for debuggability
            ?assertNotEqual(nomatch, binary:match(Reason, <<"totally_bogus_option">>));
        {error, _} ->
            %% s3 backend not compiled into this build -- rejected before
            %% the offending key is ever inspected, nothing to redact
            ok
    end,
    ok.

%% "blob" is the explicit, valid form of the default backend -- exercises
%% the full att_opts parse-and-thread path succeeding, without needing
%% real S3 infrastructure (bucket/credentials) at all.
t_create_db_att_opts_blob_explicit(Config) ->
    B = base(Config),
    {201, Resp} = req_json(put, B ++ "/db/attoptsblob",
                           #{<<"att_opts">> => #{<<"backend">> => <<"blob">>}}),
    ?assertEqual(true, maps:get(<<"ok">>, Resp)),
    {201, _} = req_json(put, url("/doc/d1", B), #{}),
    ok.

%% Documented, pre-existing limitation (not introduced by this change):
%% create_only/expected_etag are S3-specific Opts keys the default
%% RocksDB (blob) backend's put/6 never inspects -- the header reaches
%% the backend, but isn't enforced. Two writes with the "only if absent"
%% header both succeed rather than the second one conflicting.
t_attachment_conditional_headers_unenforced_on_blob(Config) ->
    B = base(Config),
    {201, _} = req_json(put, url("/doc/cond-doc", B), #{}),
    Headers = [{<<"if-none-match">>, <<"*">>}],
    {201, _} = req_h(put, url("/doc/cond-doc/att/f.txt", B), Headers, <<"first">>),
    {201, _} = req_h(put, url("/doc/cond-doc/att/f.txt", B), Headers, <<"second">>),
    {200, Body} = req_raw(get, url("/doc/cond-doc/att/f.txt", B)),
    ?assertEqual(<<"second">>, Body),
    ok.

t_attachment_bad_if_none_match(Config) ->
    B = base(Config),
    {201, _} = req_json(put, url("/doc/bad-inm-doc", B), #{}),
    Headers = [{<<"if-none-match">>, <<"\"some-etag\"">>}],
    {400, Err} = req_h(put, url("/doc/bad-inm-doc/att/f.txt", B), Headers, <<"x">>),
    ?assertEqual(<<"bad_if_none_match">>, maps:get(<<"error">>, Err)),
    ok.

%% Without barrel_design the design routes answer 501.
t_design_routes_unavailable(Config) ->
    case whereis(barrel_design_sup) of
        undefined ->
            B = ?config(base, Config),
            Db = B ++ "/db/" ++ ?DB,
            {501, #{<<"error">> := <<"designs_unavailable">>}} = req(get, Db ++ "/_design", <<>>),
            {501, _} = req(get, Db ++ "/_design/x/_view/v", <<>>),
            ok;
        _ ->
            {skip, barrel_design_running}
    end.

%% An open server refuses statement writes unless the operator allows
%% unauthenticated management, and never writes barrel_design's catalog.
t_open_server_design_guard(Config) ->
    B = ?config(base, Config),
    Db = B ++ "/db/" ++ ?DB,
    {403, #{<<"error">> := <<"auth_required">>}} =
        req_json(put, Db ++ "/doc/barrel_design:d:1:publish:00", #{}),
    {403, #{<<"error">> := <<"auth_required">>}} =
        req_json(post, Db ++ "/_bulk_docs", #{<<"docs">> => [#{<<"id">> => <<"barrel_design:x">>}]}),
    application:set_env(barrel_server, designs, #{allow_unauthenticated_management => true}),
    try
        {201, _} = req_json(put, Db ++ "/doc/barrel_design:d:1:publish:00", #{}),
        {403, #{<<"error">> := <<"reserved_for_design_service">>}} =
            req_json(put, Db ++ "/_sync/local/barrel_design%2Fdesign%2Fd", #{})
    after
        application:unset_env(barrel_server, designs)
    end.
