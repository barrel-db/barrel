%% Data written by barrel_design at commit 4c84c47 (fixtures/
%% design-4c84c47.tar.gz, made by fixtures/make_4c84c47.sh) opens with
%% the current code: views resume at their generation with the same
%% rows and no guest call for indexed documents, new writes are indexed,
%% and reinstalling the original manifests changes nothing.
-module(barrel_design_upgrade_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([resumes_at_old_generation/1, instance_marked/1, old_record_is_local/1,
         reinstall_unchanged/1, new_write_indexed/1, purge_rebuild_keeps_installed_version/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [wait_until/2, wait_caught_up/2, all_rows/2, guest_calls/0]).

all() ->
    [resumes_at_old_generation, instance_marked, old_record_is_local, reinstall_unchanged,
     new_write_indexed, purge_rebuild_keeps_installed_version].

init_per_suite(Config) ->
    Priv = ?config(priv_dir, Config),
    Fixture = filename:join([?config(data_dir, Config), "..", "fixtures", "design-4c84c47.tar.gz"]),
    ok = erl_tar:extract(fixture(Fixture), [compressed, {cwd, Priv}]),
    {ok, [Expected]} = file:consult(filename:join(Priv, "expected.config")),
    ok = barrel_design_test_util:start(Config, #{discover_ms => 100}),
    Calls = guest_calls(),
    #{db := Db} = Expected,
    {ok, _} = barrel_docdb:create_db(Db),
    [{expected, Expected}, {calls, Calls} | Config].

%% ct's data_dir is next to the suite; the fixture sits in fixtures/.
fixture(Path) ->
    case filelib:is_file(Path) of
        true -> Path;
        false ->
            Here = filename:dirname(code:which(?MODULE)),
            hd([P || P <- [filename:join([Here, "fixtures", "design-4c84c47.tar.gz"]),
                           filename:join([Here, "..", "..", "..", "..", "apps", "barrel_design",
                                          "test", "fixtures", "design-4c84c47.tar.gz"])],
                     filelib:is_file(P)])
    end.

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

views(Config) ->
    #{served := Served} = ?config(expected, Config),
    Served.

%%====================================================================
%% Cases
%%====================================================================

resumes_at_old_generation(Config) ->
    #{db := Db} = ?config(expected, Config),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =/= {error, not_found} end, 10000),
    lists:foreach(fun({View, #{generation := G, rows := Rows, groups := Groups}}) ->
        ok = wait_caught_up(Db, View),
        {ok, #{generation := G}} = barrel_design:status(Db, View),
        ?assertEqual({ok, Rows}, all_rows(Db, View)),
        {ok, Got, _} = barrel_design:query(Db, View, #{group_level => 1, limit => 1000}),
        ?assertEqual(Groups, Got)
    end, views(Config)),
    ?assertEqual(?config(calls, Config), guest_calls()).

instance_marked(Config) ->
    #{db := Db} = ?config(expected, Config),
    {ok, Inst} = barrel_docdb:db_instance_id(Db),
    Marker = filename:join(barrel_design_store:instance_dir(Db, Inst), "BARREL_DESIGN_INSTANCE"),
    {ok, Bin} = file:read_file(Marker),
    ?assertEqual(#{<<"db">> => Db, <<"instance">> => Inst}, json:decode(Bin)).

%% Catalog documents from before marks existed are local installs.
old_record_is_local(Config) ->
    #{db := Db, installed := Installed} = ?config(expected, Config),
    [begin
         {ok, #{origin := local, mark := none, provenance := none, status := active,
                design := #{name := Name}}} = barrel_design_catalog:record(Db, Name)
     end || {#{name := Name}, _} <- Installed],
    {ok, Rep} = barrel_design:published(Db),
    [#{state := local_install} = maps:get(Name, Rep, #{state => local_install})
     || {#{name := Name}, _} <- Installed].

reinstall_unchanged(Config) ->
    #{db := Db, installed := Installed, module := Digest} = ?config(expected, Config),
    lists:foreach(fun({Design, Signatures}) ->
        {ok, #{outcome := unchanged, views := Vs}} = barrel_design:install(Db, Design, #{}),
        ?assertEqual(Signatures, maps:map(fun(_, #{signature := S}) -> S end, Vs))
    end, Installed),
    _ = Digest,
    ok.

new_write_indexed(Config) ->
    #{db := Db} = ?config(expected, Config),
    {ok, _} = barrel_docdb:put_doc(Db, #{<<"id">> => <<"inv-9999">>, <<"type">> => <<"invoice">>,
                                         <<"customer">> => <<"Zed">>, <<"status">> => <<"open">>,
                                         <<"due_on">> => <<"2026-12-31">>,
                                         <<"line_cents">> => [5]}),
    lists:foreach(fun({View, _}) ->
        ok = wait_caught_up(Db, View),
        {ok, Rows, _} = barrel_design:query(Db, View, #{key_prefix => [<<"Zed">>], reduce => false}),
        ?assertMatch([#{id := <<"inv-9999">>}], Rows)
    end, views(Config)).

%% State with v1 serving from a checkpoint older than the tombstone
%% purge window and an incomplete v2 build: the purge rebuild builds v2,
%% the installed definition, and the deleted invoice whose stub was
%% purged has no row.
purge_rebuild_keeps_installed_version(_Config) ->
    Db = <<"up_purge">>,
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db, #{tombstone_purge_after => 1}),
    Inv = fun(I) ->
        barrel_design_test_util:invoice(integer_to_binary(I), lists:nth(1 + I rem 2,
            [<<"Ada">>, <<"Bea">>]), <<"open">>, <<"2026-12-0", (integer_to_binary(I))/binary>>,
            [100 * I])
    end,
    [{ok, _} = barrel_docdb:put_doc(Db, Inv(I)) || I <- lists:seq(1, 4)],
    View = fun(Path) -> #{select => <<"SELECT * FROM db WHERE type = 'invoice'">>,
                          key => #{path => [Path], type => text},
                          value => #{sum => [<<"line_cents">>]}, reduce => '_sum'} end,
    V1 = barrel_design_test_util:design(<<"pg">>, 1, #{<<"v">> => View(<<"customer">>)}),
    V2 = barrel_design_test_util:design(<<"pg">>, 2, #{<<"v">> => View(<<"due_on">>)}),
    Ref = {<<"pg">>, <<"v">>},
    {ok, _} = barrel_design:install(Db, V1, #{}),
    ok = wait_caught_up(Db, Ref),
    {ok, Inst} = barrel_docdb:db_instance_id(Db),
    {ok, N2} = barrel_design_manifest:normalize(V2),
    #{views := #{<<"v">> := Def2}} = N2,
    Sig2 = barrel_design_manifest:signature(Def2),
    %% no discovery restarts the worker while its state is rewritten
    ok = sys:suspend(barrel_design_dbs),
    {ok, #{pid := W}} = barrel_design_dbs:lookup(Db),
    ok = gen_server:stop(W),
    %% invoice 4 is deleted while nobody follows, and its stub purged
    {ok, #{<<"_rev">> := Rev}} = barrel_docdb:get_doc(Db, <<"4">>),
    {ok, _} = barrel_docdb:delete_doc(Db, <<"4">>, #{rev => Rev}),
    {ok, Pid} = barrel_docdb:db_pid(Db),
    _ = barrel_db_server:sweep_retention(Pid, erlang:system_time(millisecond) + 10000),
    ok = barrel_design_catalog:put_design(Db, N2),
    {ok, Env} = barrel_docdb:store_env(Db),
    {ok, Store} = barrel_design_store:open(barrel_design_store:instance_dir(Db, Inst), Env),
    Vid = barrel_design_index:view_id(<<"pg">>, <<"v">>),
    {ok, State} = barrel_design_index:read_state(Store, Vid),
    #{current := Cur, next_gen := Next} = State,
    Old = erlang:system_time(millisecond) - 10000,
    State1 = State#{current := Cur#{checkpoint := <<Old:64, 0:32>>},
                    building := #{gen => Next, def => Def2, signature => Sig2, version => 2,
                                  checkpoint => <<0:96>>, complete => false},
                    next_gen := Next + 1},
    ok = barrel_design_store:write(Store, [barrel_design_index:state_op(Vid, State1)]),
    ok = barrel_design_store:close(Store),
    ok = sys:resume(barrel_design_dbs),
    {ok, _} = barrel_design_dbs:ensure(Db, restore),
    ok = wait_until(fun() ->
        case barrel_design:status(Db, Ref) of
            {ok, #{status := complete, version := 2} = St} -> not maps:is_key(rebuilding, St);
            _ -> false
        end
    end, 15000),
    {ok, #{signature := Sig}} = barrel_design:status(Db, Ref),
    ?assertEqual(binary:encode_hex(Sig2, lowercase), Sig),
    {ok, Rows} = all_rows(Db, Ref),
    ?assertEqual([<<"1">>, <<"2">>, <<"3">>], lists:sort([Id || #{id := Id} <- Rows])),
    ?assertEqual(lists:sort([<<"2026-12-01">>, <<"2026-12-02">>, <<"2026-12-03">>]),
                 lists:sort([K || #{key := K} <- Rows])),
    ok = barrel_design:uninstall(Db, <<"pg">>),
    _ = barrel_docdb:delete_db(Db).
