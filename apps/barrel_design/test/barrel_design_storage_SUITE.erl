%% barrel_design's data_dir is a docdb reserved path: no database name,
%% data_dir, restore or branch reaches it, in either startup order, and
%% cleanup removes only directories marked as this database's instances.
%% Databases are found by discovery, without any call.
-module(barrel_design_storage_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([colliding_names/1, sibling_database/1, refusals/1, root_inside_docdb/1,
         database_first/1, unmarked_survive_empty_catalog/1,
         unmarked_survive_other_instances/1, attached_without_call/1,
         restart_resumes_by_discovery/1, registry_restart/1,
         reservation_replaced_at_boundary/1, store_opens_only_while_reserved/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [wait_until/2, wait_caught_up/2, normalized_view/2]).

-define(V, {<<"st">>, <<"by_n">>}).

all() ->
    [colliding_names, sibling_database, refusals, root_inside_docdb, database_first,
     unmarked_survive_empty_catalog, unmarked_survive_other_instances,
     attached_without_call, restart_resumes_by_discovery, registry_restart,
     reservation_replaced_at_boundary, store_opens_only_while_reserved].

init_per_suite(Config) ->
    ok = barrel_design_test_util:start(Config, #{discover_ms => 100}),
    Config.

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(_Case, Config) ->
    Priv = ?config(priv_dir, Config),
    [{root, filename:join(Priv, "design")}, {priv, Priv} | Config].

end_per_testcase(_Case, _Config) ->
    _ = meck:unload(),
    [begin _ = barrel_design:uninstall(Db, <<"st">>), barrel_docdb:delete_db(Db) end
     || Db <- barrel_docdb:list_dbs(), Db =/= <<"_barrel_system">>],
    {ok, _} = application:ensure_all_started(barrel_design),
    ok.

design() ->
    barrel_design_test_util:design(<<"st">>, 1, #{<<"by_n">> => #{
        select => <<"SELECT * FROM db WHERE type = 'n'">>,
        key => #{path => [<<"n">>], type => i64},
        value => #{type => i64, path => [<<"n">>]}, reduce => '_sum'}}).

with_view(Db, N) ->
    {ok, _} = barrel_docdb:create_db(Db),
    [{ok, _} = barrel_docdb:put_doc(Db, #{<<"id">> => integer_to_binary(I),
                                          <<"type">> => <<"n">>, <<"n">> => I})
     || I <- lists:seq(1, N)],
    {ok, _} = barrel_design:install(Db, design(), #{}),
    ok = wait_caught_up(Db, ?V).

total(Db) ->
    {ok, [#{value := V}], _} = barrel_design:query(Db, ?V, #{group_level => 0}),
    V.

tree(Dir) ->
    case file:list_dir(Dir) of
        {ok, Names} ->
            lists:sort([{N, case filelib:is_dir(filename:join(Dir, N)) of
                                true -> tree(filename:join(Dir, N));
                                false -> element(2, file:read_file(filename:join(Dir, N)))
                            end} || N <- Names]);
        {error, _} ->
            missing
    end.

%% Directory names two levels down: what a refused operation would add.
%% (A live store's own files keep changing.)
dirs(Root) ->
    {ok, Top} = file:list_dir(Root),
    lists:sort([{N, case file:list_dir(filename:join(Root, N)) of
                        {ok, Sub} -> lists:sort(Sub);
                        {error, _} -> file
                    end} || N <- Top]).

%%====================================================================
%% Cases
%%====================================================================

%% Names a database could use to land on the root do not reach it.
colliding_names(_Config) ->
    ok = with_view(<<"keeper">>, 10),
    lists:foreach(fun(Name) ->
        {ok, _} = barrel_docdb:create_db(Name),
        {ok, _} = barrel_docdb:put_doc(Name, #{<<"id">> => <<"x">>}),
        ok = barrel_docdb:delete_db(Name),
        ?assertEqual(55, total(<<"keeper">>))
    end, [<<"design">>, <<"_design">>, <<"barrel_design">>]).

%% The root's parent holds other databases safely.
sibling_database(Config) ->
    {ok, _} = barrel_docdb:create_db(<<"other">>, #{data_dir => ?config(priv, Config)}),
    {ok, _} = barrel_docdb:put_doc(<<"other">>, #{<<"id">> => <<"x">>}),
    ok = barrel_docdb:close_db(<<"other">>),
    ok = barrel_docdb:delete_db(<<"other">>).

refusals(Config) ->
    Root = ?config(root, Config),
    Priv = ?config(priv, Config),
    ok = with_view(<<"keeper">>, 10),
    Before = dirs(Root),
    {error, {reserved_path, _}} = barrel_docdb:create_db(<<"x">>, #{data_dir => Root}),
    {error, {reserved_path, _}} =
        barrel_docdb:create_db(<<"x">>, #{data_dir => filename:join(Root, "keeper")}),
    %% a closed database resolved to the root itself
    {error, {reserved_path, _}} = barrel_docdb:delete_db(<<"design">>, #{data_dir => Priv}),
    {ok, _} = barrel_docdb:backup_db(<<"keeper">>, filename:join(Priv, "bk")),
    {error, {reserved_path, _}} = barrel_db_backup:restore(
        filename:join(Priv, "bk"), <<"design">>, #{data_dir => Priv, open => false}),
    {error, {reserved_path, _}} =
        barrel_docdb:branch_db(<<"keeper">>, <<"twig">>, #{data_dir => Root}),
    ?assertEqual(Before, dirs(Root)),
    ?assertEqual(55, total(<<"keeper">>)),
    ok = file:del_dir_r(filename:join(Priv, "bk")).

root_inside_docdb(Config) ->
    {ok, DocDir} = application:get_env(barrel_docdb, data_dir),
    with_root(filename:join(DocDir, "design"), fun() ->
        ?assertMatch({error, _}, application:ensure_all_started(barrel_design))
    end, Config).

%% A database at the future root keeps it: barrel_design does not start
%% and the database's files are untouched.
database_first(Config) ->
    Priv = ?config(priv, Config),
    {ok, _} = barrel_docdb:create_db(<<"root2">>, #{data_dir => Priv}),
    {ok, _} = barrel_docdb:put_doc(<<"root2">>, #{<<"id">> => <<"x">>}),
    ok = barrel_docdb:close_db(<<"root2">>),
    Path = filename:join(Priv, "root2"),
    Before = tree(Path),
    with_root(Path, fun() ->
        ?assertMatch({error, _}, application:ensure_all_started(barrel_design)),
        ?assertEqual(Before, tree(Path))
    end, Config),
    ok = barrel_docdb:delete_db(<<"root2">>).

with_root(Root, Fun, Config) ->
    ok = application:stop(barrel_design),
    ok = application:set_env(barrel_design, data_dir, Root),
    try Fun()
    after
        _ = application:stop(barrel_design),
        ok = application:set_env(barrel_design, data_dir, ?config(root, Config))
    end.

%% The empty-catalog branch removes the marked instance directory and
%% nothing else.
unmarked_survive_empty_catalog(Config) ->
    Root = ?config(root, Config),
    ok = with_view(<<"emptied">>, 3),
    {ok, #{checkpoint := #{instance_id := Inst}}} = barrel_design:status(<<"emptied">>, ?V),
    ok = barrel_design:uninstall(<<"emptied">>, <<"st">>),
    DbDir = barrel_design_store:db_dir(<<"emptied">>),
    Junk = filename:join(DbDir, "junk"),
    ok = file:make_dir(Junk),
    ok = file:write_file(filename:join(Junk, "f"), <<"keep">>),
    Loose = filename:join(Root, "loose"),
    ok = filelib:ensure_path(Loose),
    ok = application:stop(barrel_design),
    {ok, _} = application:ensure_all_started(barrel_design),
    InstDir = filename:join(DbDir, binary_to_list(Inst)),
    ok = wait_until(fun() -> not filelib:is_dir(InstDir) end, 10000),
    {ok, <<"keep">>} = file:read_file(filename:join(Junk, "f")),
    ?assert(filelib:is_dir(Loose)),
    ok = file:del_dir_r(Loose).

%% Other instances go only when their marker names this database.
unmarked_survive_other_instances(Config) ->
    _ = Config,
    ok = with_view(<<"multi">>, 3),
    DbDir = barrel_design_store:db_dir(<<"multi">>),
    Old = filename:join(DbDir, "oldinst"),
    ok = filelib:ensure_path(Old),
    ok = file:write_file(filename:join(Old, "BARREL_DESIGN_INSTANCE"),
                         json:encode(#{db => <<"multi">>, instance => <<"oldinst">>})),
    Foreign = filename:join(DbDir, "foreign"),
    ok = filelib:ensure_path(Foreign),
    ok = file:write_file(filename:join(Foreign, "BARREL_DESIGN_INSTANCE"),
                         json:encode(#{db => <<"elsewhere">>, instance => <<"foreign">>})),
    Plain = filename:join(DbDir, "plain"),
    ok = filelib:ensure_path(Plain),
    ok = application:stop(barrel_design),
    {ok, _} = application:ensure_all_started(barrel_design),
    ok = wait_until(fun() -> not filelib:is_dir(Old) end, 10000),
    ?assert(filelib:is_dir(Foreign)),
    ?assert(filelib:is_dir(Plain)),
    ?assertEqual(6, total(<<"multi">>)).

%% A database seen without a design is checked again on every poll: a
%% catalog entry written later is followed with no call.
attached_without_call(_Config) ->
    Db = <<"later">>,
    {ok, _} = barrel_docdb:create_db(Db),
    [{ok, _} = barrel_docdb:put_doc(Db, #{<<"id">> => integer_to_binary(I),
                                          <<"type">> => <<"n">>, <<"n">> => I})
     || I <- lists:seq(1, 4)],
    timer:sleep(300),
    {error, not_found} = barrel_design_dbs:lookup(Db),
    {ok, Design} = barrel_design_manifest:normalize(design()),
    ok = barrel_design_catalog:put_design(Db, Design),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =/= {error, not_found} end, 5000),
    ok = wait_caught_up(Db, ?V),
    ?assertEqual(10, total(Db)).

restart_resumes_by_discovery(_Config) ->
    ok = with_view(<<"resumed">>, 5),
    ok = application:stop(barrel_design),
    {ok, _} = barrel_docdb:put_doc(<<"resumed">>, #{<<"id">> => <<"6">>, <<"type">> => <<"n">>,
                                                    <<"n">> => 6}),
    {ok, _} = application:ensure_all_started(barrel_design),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(<<"resumed">>) =/= {error, not_found} end,
                    5000),
    ok = wait_caught_up(<<"resumed">>, ?V),
    ?assertEqual(21, total(<<"resumed">>)).

%% docdb's registry restarts: barrel_design's tree restarts behind its
%% reservation, which holds again, and views serve.
registry_restart(Config) ->
    ok = with_view(<<"steady">>, 4),
    Holder = whereis(barrel_design_reservation),
    exit(whereis(barrel_docdb_paths), kill),
    %% the holder's new process, once its reservation holds again
    Root = ?config(root, Config),
    ok = wait_until(fun() ->
        H = whereis(barrel_design_reservation),
        is_pid(H) andalso H =/= Holder andalso
            lists:member(Root, maps:get(reserved, barrel_docdb_paths:info()))
    end, 10000),
    {error, {reserved_path, _}} =
        barrel_docdb:create_db(<<"x">>, #{data_dir => ?config(root, Config)}),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(<<"steady">>) =/= {error, not_found} end,
                    5000),
    ok = wait_caught_up(<<"steady">>, ?V),
    ?assertEqual(10, total(<<"steady">>)).

%% docdb's registry is replaced after it granted barrel_design's
%% reservation and before the reservation returned to its owner. The
%% owner watches the registry that granted it, so it stops, and its
%% restart reserves the root again at the new registry.
reservation_replaced_at_boundary(Config) ->
    Root = ?config(root, Config),
    ok = with_view(<<"bound">>, 3),
    Self = self(),
    Once = atomics:new(1, []),
    ok = meck:new(barrel_docdb_paths_client, [passthrough]),
    ok = meck:expect(barrel_docdb_paths_client, reserve_watched, fun(P, T) ->
        R = meck:passthrough([P, T]),
        case atomics:compare_exchange(Once, 1, 0, 1) of
            ok ->
                Self ! {granted, self(), whereis(barrel_docdb_paths)},
                receive go -> ok end;
            _ -> ok
        end,
        R
    end),
    exit(whereis(barrel_design_reservation), kill),
    {Owner, Reg} = receive {granted, O, G} -> {O, G} after 10000 -> error(no_grant) end,
    OwnerMon = erlang:monitor(process, Owner),
    exit(Reg, kill),
    ok = wait_until(fun() ->
        R = whereis(barrel_docdb_paths), is_pid(R) andalso R =/= Reg
    end, 5000),
    Owner ! go,
    receive {'DOWN', OwnerMon, process, Owner, _} -> ok
    after 10000 -> error(owner_kept_a_lost_reservation)
    end,
    ok = wait_until(fun() ->
        H = whereis(barrel_design_reservation),
        is_pid(H) andalso H =/= Owner andalso barrel_docdb:path_reservation(Root) =:= {ok, H}
    end, 10000),
    meck:unload(barrel_docdb_paths_client),
    {error, {reserved_path, _}} = barrel_docdb:create_db(<<"x">>, #{data_dir => Root}),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(<<"bound">>) =/= {error, not_found} end,
                    5000),
    ok = wait_caught_up(<<"bound">>, ?V),
    ?assertEqual(6, total(<<"bound">>)).

%% Across a registry restart, every store open follows, in the same
%% process, a confirmation that the running registry holds the root for
%% the running reservation owner, and every database process that opened
%% a store under the old reservation is gone before the first new open.
store_opens_only_while_reserved(_Config) ->
    ok = with_view(<<"traced">>, 3),
    {ok, #{pid := OldWorker}} = barrel_design_dbs:lookup(<<"traced">>),
    OldOwner = whereis(barrel_design_reservation),
    Self = self(),
    Tracer = spawn_link(fun() -> collect(Self, []) end),
    S = trace:session_create(design_opens, Tracer, []),
    _ = trace:function(S, {barrel_design_reservation, held, 0}, [{'_', [], [{return_trace}]}],
                       [local]),
    _ = trace:function(S, {barrel_design_store, open, 2}, true, [local]),
    _ = trace:process(S, all, true, [call, monotonic_timestamp]),
    _ = trace:process(S, OldWorker, true, [procs, monotonic_timestamp]),
    _ = trace:process(S, OldOwner, true, [procs, monotonic_timestamp]),
    Reg = whereis(barrel_docdb_paths),
    exit(Reg, kill),
    ok = wait_until(fun() ->
        H = whereis(barrel_design_reservation),
        is_pid(H) andalso H =/= OldOwner
    end, 10000),
    ok = wait_until(fun() ->
        case barrel_design_dbs:lookup(<<"traced">>) of
            {ok, #{pid := P}} -> P =/= OldWorker;
            _ -> false
        end
    end, 10000),
    ok = wait_caught_up(<<"traced">>, ?V),
    _ = trace:session_destroy(S),
    Tracer ! {done, Self},
    Events = receive {events, E} -> E after 5000 -> error(no_events) end,
    Opens = [{P, T} || {trace_ts, P, call, {barrel_design_store, open, _}, T} <- Events],
    ?assertNotEqual([], Opens),
    lists:foreach(fun({P, T}) ->
        Held = [R || {trace_ts, P0, return_from, {barrel_design_reservation, held, 0}, R, T0}
                         <- Events, P0 =:= P, T0 < T],
        ?assertMatch([_ | _], Held),
        ?assertEqual(true, lists:last(Held))
    end, Opens),
    [OldExit] = [T || {trace_ts, P, exit, _, T} <- Events, P =:= OldWorker],
    [OwnerExit] = [T || {trace_ts, P, exit, _, T} <- Events, P =:= OldOwner],
    ?assert(lists:all(fun({_, T}) -> T > OldExit andalso T > OwnerExit end, Opens)),
    ?assertEqual(6, total(<<"traced">>)).

collect(Parent, Acc) ->
    receive
        {done, Parent} -> Parent ! {events, lists:reverse(Acc)};
        Event -> collect(Parent, [Event | Acc])
    end.
