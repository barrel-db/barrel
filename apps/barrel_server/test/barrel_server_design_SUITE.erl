%%% @doc The design routes with barrel_design running (the design_server
%%% profile, OTP 29): installs in JSON and CBOR, reads, cursors, rights,
%%% body caps, signed publication, the protected catalog and deadlines
%%% over HTTP. Skipped when barrel_design is not built.
-module(barrel_server_design_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([t_json_install_and_read/1, t_cbor_and_wat_installs/1, t_manage_views/1,
         t_rights/1, t_errors/1, t_body_cap/1, t_signed_body_cap/1, t_publish/1,
         t_catalog_write_refused/1, t_bql_deadline_resumes/1, t_view_route_timeout/1,
         t_bql_timeout_shapes/1, t_view_timeout_bodies/1, t_refresh_timeout_bodies/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-define(ROOT, <<"design-root-token">>).
-define(KEYID, <<"design-signer">>).
-define(SELECT, <<"SELECT * FROM db WHERE type = 'sale'">>).

all() ->
    [t_json_install_and_read, t_cbor_and_wat_installs, t_manage_views, t_rights, t_errors,
     t_body_cap, t_signed_body_cap, t_publish, t_catalog_write_refused,
     t_bql_deadline_resumes, t_view_route_timeout, t_bql_timeout_shapes, t_view_timeout_bodies,
     t_refresh_timeout_bodies].

init_per_suite(Config) ->
    case code:which(barrel_design) of
        non_existing -> {skip, barrel_design_not_built};
        _ -> start(Config)
    end.

start(Config) ->
    Priv = ?config(priv_dir, Config),
    {Pub, SigPriv} = crypto:generate_key(eddsa, ed25519),
    {_, PubPriv} = crypto:generate_key(eddsa, ed25519),
    application:load(barrel_server),
    application:set_env(barrel_server, data_dir, filename:join(Priv, "docdb")),
    application:set_env(barrel_server, http_port, 0),
    application:set_env(barrel_server, auth, #{accept => [bearer, signed], tokens => [?ROOT],
                                               signers => #{?KEYID => Pub},
                                               skew_ms => 300000}),
    application:load(barrel_design),
    application:set_env(barrel_design, data_dir, filename:join(Priv, "design")),
    application:set_env(barrel_design, discover_ms, 100),
    application:set_env(barrel_design, publisher,
                        #{key_id => <<"node">>, private_key => PubPriv, may_sign => #{all => all}}),
    {ok, _} = application:ensure_all_started(barrel_server),
    {ok, _} = application:ensure_all_started(barrel_design),
    {ok, _} = application:ensure_all_started(hackney),
    Children = supervisor:which_children(barrel_server_sup),
    {_, Pid, _, _} = lists:keyfind(barrel_server_http, 1, Children),
    Base = "http://127.0.0.1:" ++ integer_to_list(barrel_server_test:h1_port(Pid)),
    Wat = file_text("by_customer.wat"),
    {ok, D, Bytes} = barrel_design:module({wat, Wat}),
    [{base, Base}, {sig_priv, SigPriv}, {wat, Wat}, {digest, D}, {wasm, Bytes} | Config].

end_per_suite(_Config) ->
    application:stop(barrel_design),
    application:stop(barrel_server),
    [application:unset_env(barrel_server, K) || K <- [auth, designs]],
    ok.

init_per_testcase(Case, Config) ->
    Db = atom_to_binary(Case),
    {201, _} = req(put, url(Config, Db, ""), [], <<>>),
    [{ok, _} = barrel_docdb:put_doc(Db, sale(I)) || I <- lists:seq(1, 150)],
    [{db, Db} | Config].

end_per_testcase(_Case, Config) ->
    _ = meck:unload(),
    application:unset_env(barrel_server, designs),
    _ = req(delete, url(Config, ?config(db, Config), ""), [], <<>>),
    ok.

%%====================================================================
%% Helpers
%%====================================================================

file_text(Name) ->
    Here = filename:dirname(code:which(?MODULE)),
    [P | _] = [F || D <- [filename:join([Here, "..", "..", "barrel_design", "test", "guests"]),
                          filename:join([Here, "..", "..", "..", "..", "apps", "barrel_design",
                                         "test", "guests"])],
                    F <- [filename:join(D, Name)], filelib:is_file(F)],
    {ok, B} = file:read_file(P),
    B.

sale(I) ->
    #{<<"id">> => iolist_to_binary(io_lib:format("s~4..0B", [I])), <<"type">> => <<"sale">>,
      <<"customer">> => lists:nth(1 + I rem 3, [<<"Ada">>, <<"Bea">>, <<"Cy">>]),
      <<"cents">> => I}.

native(Name, Extra) ->
    #{<<"name">> => Name, <<"version">> => 1, <<"views">> => #{<<"v">> => maps:merge(#{
        <<"select">> => ?SELECT,
        <<"key">> => #{<<"path">> => [<<"customer">>], <<"type">> => <<"text">>},
        <<"value">> => #{<<"path">> => [<<"cents">>], <<"type">> => <<"i64">>},
        <<"reduce">> => <<"_sum">>}, Extra)}}.

wasm(Config, Name) ->
    #{<<"name">> => Name, <<"version">> => 1, <<"views">> => #{<<"v">> => #{
        <<"select">> => ?SELECT,
        <<"map">> => #{<<"module">> => hex(?config(digest, Config)),
                       <<"fields">> => [#{<<"path">> => [<<"customer">>], <<"type">> => <<"text">>},
                                        #{<<"path">> => [<<"cents">>], <<"type">> => <<"i64">>}]},
        <<"key">> => #{<<"type">> => <<"text">>}, <<"value">> => #{<<"type">> => <<"i64">>},
        <<"reduce">> => <<"_sum">>}}}.

hex(B) -> binary:encode_hex(B, lowercase).

url(Config, Db, Tail) ->
    ?config(base, Config) ++ "/db/" ++ binary_to_list(Db) ++ Tail.

bearer() -> [{<<"authorization">>, <<"Bearer ", ?ROOT/binary>>}].
bearer(T) -> [{<<"authorization">>, <<"Bearer ", T/binary>>}].

req(Method, Url, Headers, Body) ->
    {ok, S, _H, RB} = hackney:request(Method, list_to_binary(Url), Headers ++ bearer_if(Headers),
                                      Body, [with_body]),
    {S, decode(RB)}.

bearer_if(Headers) ->
    case lists:keymember(<<"authorization">>, 1, Headers) of
        true -> [];
        false -> bearer()
    end.

decode(<<>>) -> <<>>;
decode(B) -> try json:decode(B) catch _:_ -> B end.

jput(Url, Body) -> jput(Url, [], Body).
jput(Url, H, Body) ->
    req(put, Url, [{<<"content-type">>, <<"application/json">>} | H], json:encode(Body)).

install(Config, Design, Modules) ->
    jput(url(Config, ?config(db, Config), "/_design/" ++ binary_to_list(maps:get(<<"name">>, Design))),
         #{<<"design">> => Design, <<"modules">> => Modules}).

view(Config, Name, Query) ->
    req(get, url(Config, ?config(db, Config), "/_design/" ++ Name ++ "/_view/v" ++ Query), [], <<>>).

caught_up(Config, Name) ->
    {200, _} = req(post, url(Config, ?config(db, Config), "/_design/" ++ Name ++ "/_view/v/_refresh"
                             "?timeout_ms=10000"), [], <<>>),
    ok.

ndjson(Bin) ->
    [json:decode(L) || L <- binary:split(Bin, <<"\n">>, [global, trim_all])].

bql(Config, Body) ->
    Url = list_to_binary(url(Config, ?config(db, Config), "/query")),
    {ok, 200, _, RB} = hackney:request(post, Url, [{<<"content-type">>, <<"application/json">>}
                                                   | bearer()],
                                       json:encode(Body), [with_body]),
    ndjson(RB).

%%====================================================================
%% Cases
%%====================================================================

t_json_install_and_read(Config) ->
    Db = ?config(db, Config),
    {200, #{<<"outcome">> := <<"installed">>}} = install(Config, native(<<"n">>, #{}), #{}),
    ok = caught_up(Config, "n"),
    {200, #{<<"designs">> := #{<<"n">> := #{<<"version">> := 1}}}} =
        req(get, url(Config, Db, "/_design"), [], <<>>),
    {200, #{<<"name">> := <<"n">>, <<"views">> := #{<<"v">> := _}}} =
        req(get, url(Config, Db, "/_design/n"), [], <<>>),
    {200, #{<<"rows">> := Groups}} = view(Config, "n", "?group_level=exact"),
    ?assertEqual(3, length(Groups)),
    {200, #{<<"rows">> := [#{<<"key">> := <<"Bea">>} | _]}} =
        view(Config, "n", "?reduce=false&key=%22Bea%22&limit=5"),
    %% paging with continuations
    All = pages(Config, "?reduce=false&limit=40", undefined, []),
    ?assertEqual(150, length(All)),
    %% wait_for: instance id and base64url last_seq
    {ok, #{instance_id := Inst, last_seq := Seq}} = barrel_docdb:db_observed_version(Db),
    W = binary_to_list(<<Inst/binary, ".", (base64:encode(Seq, #{mode => urlsafe, padding => false}))/binary>>),
    {200, _} = view(Config, "n", "?wait_for=" ++ W ++ "&timeout_ms=5000").

pages(Config, Q, Cont, Acc) ->
    Query = case Cont of undefined -> Q; _ -> Q ++ "&continuation=" ++ binary_to_list(Cont) end,
    case view(Config, "n", Query) of
        {200, #{<<"rows">> := Rows, <<"continuation">> := C}} -> pages(Config, Q, C, Acc ++ Rows);
        {200, #{<<"rows">> := Rows}} -> Acc ++ Rows
    end.

t_cbor_and_wat_installs(Config) ->
    Db = ?config(db, Config),
    Body = barrel_docdb_codec_cbor:encode_wire(#{<<"design">> => wasm(Config, <<"c">>),
                                                <<"modules">> => #{hex(?config(digest, Config)) =>
                                                                       ?config(wasm, Config)}}),
    {200, #{<<"outcome">> := <<"installed">>}} =
        req(put, url(Config, Db, "/_design/c"), [{<<"content-type">>, <<"application/cbor">>}], Body),
    {200, _} = install(Config, wasm(Config, <<"w">>),
                       #{hex(?config(digest, Config)) => #{<<"wat">> => ?config(wat, Config)}}),
    ok = caught_up(Config, "c"),
    ok = caught_up(Config, "w"),
    ?assertEqual(view(Config, "c", "?group_level=exact"), view(Config, "w", "?group_level=exact")).

t_manage_views(Config) ->
    Db = ?config(db, Config),
    {200, _} = install(Config, native(<<"m">>, #{}), #{}),
    {200, #{<<"checkpoint">> := #{<<"instance_id">> := _}}} =
        req(post, url(Config, Db, "/_design/m/_view/v/_refresh"), [], <<>>),
    {200, #{<<"generation">> := 1}} = req(get, url(Config, Db, "/_design/m/_view/v/_status"), [], <<>>),
    {200, #{<<"generation">> := 2}} = req(post, url(Config, Db, "/_design/m/_view/v/_rebuild"), [], <<>>),
    {200, _} = req(delete, url(Config, Db, "/_design/m"), [], <<>>),
    {404, #{<<"error">> := <<"unknown_view">>}} = view(Config, "m", "").

%% A read capability reads; an admin capability installs native designs
%% but not Wasm, unless the operator lets database admins.
t_rights(Config) ->
    {ok, #{id := Sp}} = barrel_spaces:create_space(#{label => <<"design-rights">>}),
    {ok, R, _} = barrel_caps:grant(Sp, #{rights => [read]}),
    {ok, A, _} = barrel_caps:grant(Sp, #{rights => [admin]}),
    [{ok, _} = barrel_docdb:put_doc(Sp, sale(I)) || I <- lists:seq(1, 5)],
    U = fun(T) -> url(Config, Sp, T) end,
    Body = fun(D) -> #{<<"design">> => D, <<"modules">> =>
                           #{hex(?config(digest, Config)) => #{<<"wat">> => ?config(wat, Config)}}} end,
    {403, _} = jput(U("/_design/x"), bearer(R), Body(native(<<"x">>, #{}))),
    {200, _} = jput(U("/_design/x"), bearer(A), Body(native(<<"x">>, #{}))),
    %% the first build runs in the background: a read right after the
    %% install may still answer building
    {200, _} = req(post, U("/_design/x/_view/v/_refresh?timeout_ms=10000"), bearer(R), <<>>),
    {200, _} = req(get, U("/_design/x/_view/v"), bearer(R), <<>>),
    {403, _} = req(post, U("/_design/x/_view/v/_rebuild"), bearer(R), <<>>),
    {403, #{<<"error">> := <<"wasm_install_not_allowed">>}} =
        jput(U("/_design/y"), bearer(A), Body(wasm(Config, <<"y">>))),
    application:set_env(barrel_server, designs, #{wasm_installers => db_admins}),
    {200, _} = jput(U("/_design/y"), bearer(A), Body(wasm(Config, <<"y">>))).

t_errors(Config) ->
    Db = ?config(db, Config),
    {404, #{<<"error">> := <<"unknown_view">>}} = view(Config, "nope", ""),
    {200, _} = install(Config, native(<<"e">>, #{<<"build">> => <<"on_first_read">>}), #{}),
    {503, #{<<"error">> := <<"building">>}} = view(Config, "e", ""),
    {400, #{<<"error">> := <<"invalid_continuation">>}} = view(Config, "e", "?continuation=AAAA"),
    {400, #{<<"error">> := <<"invalid_parameter">>}} = view(Config, "e", "?limit=many"),
    {409, #{<<"error">> := <<"version_conflict">>}} =
        install(Config, native(<<"e">>, #{<<"select">> => <<"SELECT * FROM db WHERE type = 'x'">>}), #{}),
    {400, _} = jput(url(Config, Db, "/_design/bad"), #{<<"design">> => #{<<"name">> => 1}}).

t_body_cap(Config) ->
    application:set_env(barrel_server, designs, #{max_install_body => 2000}),
    Big = json:encode(#{<<"design">> => native(<<"b">>, #{}),
                        <<"modules">> => #{hex(<<0:256>>) => #{<<"wat">> => binary:copy(<<"x">>, 5000)}}}),
    {413, _} = req(put, url(Config, ?config(db, Config), "/_design/b"),
                   [{<<"content-type">>, <<"application/json">>}], Big),
    %% a streamed body, no declared length
    Url = list_to_binary(url(Config, ?config(db, Config), "/_design/b")),
    {ok, Ref} = hackney:request(put, Url, [{<<"content-type">>, <<"application/json">>} | bearer()],
                                stream, []),
    ok = hackney:send_body(Ref, Big),
    ok = hackney:finish_send_body(Ref),
    {ok, 413, _, _} = hackney:start_response(Ref).

%% A signed request's body is read by the auth middleware: the route's
%% cap applies there too.
t_signed_body_cap(Config) ->
    application:set_env(barrel_server, designs, #{max_install_body => 2000}),
    Path = <<"/db/", (?config(db, Config))/binary, "/_design/s">>,
    Body = binary:copy(<<"x">>, 5000),
    CH = barrel_sync_sig:content_sha256(Body),
    Auth = barrel_sync_sig:sign(?KEYID, ?config(sig_priv, Config), <<"PUT">>, Path, <<>>, CH,
                                erlang:system_time(millisecond)),
    {ok, S, _, _} = hackney:request(put, list_to_binary(?config(base, Config) ++ binary_to_list(Path)),
                                    [{<<"authorization">>, Auth},
                                     {<<"x-barrel-content-sha256">>, CH},
                                     {<<"content-type">>, <<"application/json">>}], Body,
                                    [with_body]),
    ?assertEqual(413, S).

t_publish(Config) ->
    Db = ?config(db, Config),
    {200, #{<<"state">> := <<"active">>, <<"statement">> := <<"barrel_design:p:1:publish:", _/binary>>}} =
        jput(url(Config, Db, "/_design/p"), #{<<"design">> => native(<<"p">>, #{}), <<"publish">> => true}),
    {200, #{<<"published">> := #{<<"p">> := #{<<"state">> := <<"active">>}}}} =
        req(get, url(Config, Db, "/_design/_published"), [], <<>>),
    {ok, P} = application:get_env(barrel_design, publisher),
    application:set_env(barrel_design, publisher, P#{may_sign => #{<<"other">> => all}}),
    try
        {409, #{<<"error">> := <<"not_allowed_to_publish">>}} =
            jput(url(Config, Db, "/_design/q"), #{<<"design">> => native(<<"q">>, #{}),
                                                  <<"publish">> => true})
    after
        application:set_env(barrel_design, publisher, P)
    end.

%% Rewriting the catalog record through the replication wire is refused
%% for the root token, so an older publication cannot be brought back.
t_catalog_write_refused(Config) ->
    Db = ?config(db, Config),
    {200, _} = jput(url(Config, Db, "/_design/r"), #{<<"design">> => native(<<"r">>, #{}),
                                                     <<"publish">> => true}),
    V2 = (native(<<"r">>, #{<<"select">> => <<?SELECT/binary, " AND cents > 3">>}))#{<<"version">> => 2},
    {200, _} = jput(url(Config, Db, "/_design/r"), #{<<"design">> => V2, <<"publish">> => true}),
    {403, #{<<"error">> := <<"reserved_for_design_service">>}} =
        jput(url(Config, Db, "/_sync/local/barrel_design%2Fdesign%2Fr"),
             #{<<"design">> => <<"none">>, <<"mark">> => <<"none">>}),
    {200, #{<<"published">> := #{<<"r">> := #{<<"state">> := <<"active">>,
                                               <<"mark">> := #{<<"version">> := 2}}}}} =
        req(get, url(Config, Db, "/_design/_published"), [], <<>>).

%% No deadline_ms, a view whose read timeout passes while its second page
%% is read: the stream ends with an in-band deadline and a continuation,
%% and a request carrying only that continuation completes the read.
t_bql_deadline_resumes(Config) ->
    {200, _} = install(Config, native(<<"h">>, #{<<"limits">> => #{<<"read_timeout_ms">> => 1000}}), #{}),
    ok = caught_up(Config, "h"),
    ok = meck:new(barrel_design_bql, [passthrough]),
    Calls = counters:new(1, []),
    ok = meck:expect(barrel_design_bql, run, fun(Db, A, Q, O) ->
        counters:add(Calls, 1, 1),
        _ = counters:get(Calls, 1) =:= 2 andalso timer:sleep(1100),
        meck:passthrough([Db, A, Q, O])
    end),
    Q = <<"SELECT v.id FROM view('h', 'v') AS v">>,
    First = bql(Config, #{<<"query">> => Q}),
    Rows1 = [Id || #{<<"row">> := #{<<"id">> := Id}} <- First],
    [#{<<"error">> := <<"deadline">>, <<"continuation">> := C}] =
        [L || #{<<"error">> := _} = L <- First],
    ?assertEqual(100, length(Rows1)),
    meck:unload(barrel_design_bql),
    Second = bql(Config, #{<<"query">> => Q, <<"continuation">> => C}),
    Rows2 = [Id || #{<<"row">> := #{<<"id">> := Id}} <- Second],
    ?assertEqual(150, length(lists:usort(Rows1 ++ Rows2))),
    ?assertEqual(150, length(Rows1 ++ Rows2)).

t_view_route_timeout(Config) ->
    {200, _} = install(Config, native(<<"t">>, #{}), #{}),
    ok = caught_up(Config, "t"),
    {503, #{<<"error">> := <<"timeout">>, <<"rows">> := Rows, <<"continuation">> := C}} =
        view(Config, "t", "?reduce=false&timeout_ms=0&limit=200"),
    {200, #{<<"rows">> := Rest}} = view(Config, "t", "?reduce=false&limit=200&continuation="
                                        ++ binary_to_list(C)),
    ?assertEqual(150, length(Rows ++ Rest)).

%% Over the BQL route: a streaming plan reports its deadline with a
%% continuation, a sorted grouped one without.
t_bql_timeout_shapes(Config) ->
    {200, _} = install(Config, native(<<"g">>, #{}), #{}),
    ok = caught_up(Config, "g"),
    %% each source page starts after the 1 ms deadline
    ok = meck:new(barrel_design_bql, [passthrough]),
    ok = meck:expect(barrel_design_bql, run, fun(Db, A, Q, O) ->
        timer:sleep(20),
        meck:passthrough([Db, A, Q, O])
    end),
    Streaming = bql(Config, #{<<"query">> => <<"SELECT v.id FROM view('g', 'v') AS v">>,
                              <<"deadline_ms">> => 1}),
    [#{<<"continuation">> := _}] = [L || #{<<"error">> := <<"deadline">>} = L <- Streaming],
    Sorted = bql(Config, #{<<"query">> => <<"SELECT v.key, v.value FROM view('g', 'v', group_level => 1) "
                                             "AS v ORDER BY v.value">>,
                           <<"deadline_ms">> => 1}),
    [E] = [L || #{<<"error">> := <<"deadline">>} = L <- Sorted],
    ?assertNot(maps:is_key(<<"continuation">>, E)).

%% The 503 bodies of a view read whose freshness wait expired, one per
%% shape barrel_design answers: a known checkpoint, a view still
%% building, and an indexer that did not answer.
t_view_timeout_bodies(Config) ->
    {200, _} = install(Config, native(<<"q">>, #{}), #{}),
    ok = caught_up(Config, "q"),
    Cp = #{instance_id => <<"0123456789abcdef">>, last_seq => <<1:96>>},
    Bodies = timeout_bodies(query, Config, fun() -> view(Config, "q", "") end,
                            [#{reached => Cp}, #{reached => building}, #{}]),
    ?assertEqual([#{<<"error">> => <<"timeout">>,
                    <<"reached">> => #{<<"instance_id">> => <<"0123456789abcdef">>,
                                       <<"last_seq">> => <<"AAAAAAAAAAAAAAAB">>}},
                  #{<<"error">> => <<"timeout">>, <<"reached">> => <<"building">>},
                  #{<<"error">> => <<"timeout">>}], Bodies).

%% The same three bodies for a refresh, whose Erlang answers keep their
%% own shape.
t_refresh_timeout_bodies(Config) ->
    {200, _} = install(Config, native(<<"r">>, #{}), #{}),
    ok = caught_up(Config, "r"),
    Cp = #{instance_id => <<"0123456789abcdef">>, last_seq => <<1:96>>},
    Refresh = fun() ->
        req(post, url(Config, ?config(db, Config), "/_design/r/_view/v/_refresh"), [], <<>>)
    end,
    Bodies = timeout_bodies(refresh, Config, Refresh, [Cp, building, unknown]),
    ?assertEqual([#{<<"error">> => <<"timeout">>,
                    <<"reached">> => #{<<"instance_id">> => <<"0123456789abcdef">>,
                                       <<"last_seq">> => <<"AAAAAAAAAAAAAAAB">>}},
                  #{<<"error">> => <<"timeout">>, <<"reached">> => <<"building">>},
                  #{<<"error">> => <<"timeout">>}], Bodies).

%% Each answer barrel_design gives for a timeout, through the route.
timeout_bodies(Fun, _Config, Call, Answers) ->
    ok = meck:new(barrel_design, [passthrough, no_link]),
    try
        [begin
             ok = case Fun of
                 query -> meck:expect(barrel_design, query, fun(_, _, _) -> {error, {timeout, A}} end);
                 refresh -> meck:expect(barrel_design, refresh, fun(_, _, _) -> {error, {timeout, A}} end)
             end,
             {503, Body} = Call(),
             Body
         end || A <- Answers]
    after
        meck:unload(barrel_design)
    end.
