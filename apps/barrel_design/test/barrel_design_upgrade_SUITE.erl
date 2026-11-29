%% Data written by barrel_design at commit 4c84c47 (fixtures/
%% design-4c84c47.tar.gz, made by fixtures/make_4c84c47.sh) opens with
%% the current code: views resume at their generation with the same
%% rows and no guest call for indexed documents, new writes are indexed,
%% and reinstalling the original manifests changes nothing.
-module(barrel_design_upgrade_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([resumes_at_old_generation/1, instance_marked/1, old_record_is_local/1,
         reinstall_unchanged/1, new_write_indexed/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [wait_until/2, wait_caught_up/2, all_rows/2, guest_calls/0]).

all() ->
    [resumes_at_old_generation, instance_marked, old_record_is_local, reinstall_unchanged,
     new_write_indexed].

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
