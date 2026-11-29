%% Reserved paths and database path claims exclude each other in either
%% order, through deletion, closed restores, branches and a restart of
%% the registry.
-module(barrel_docdb_paths_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2,
         end_per_testcase/2]).
-export([normalize_and_overlap/1, reserve_refuses_open_db/1, claim_refuses_reserved/1,
         sibling_paths_ok/1, docdb_data_dir_refused/1, closed_db_remembered/1,
         delete_refused_in_reserved/1, delete_keeps_claim/1, restore_closed_records/1,
         restore_into_reserved/1, branch_into_reserved/1, registry_restart/1,
         owner_exit_frees/1, static_reservation/1, registry_replaced_at_claim_boundary/1,
         registry_replaced_before_grant/1, registry_replaced_after_open/1,
         registry_unresponsive/1, late_reclaim_keeps_live_writer/1,
         refused_reclaim_closes_writer/1, forgotten_bounded/1,
         watched_reservation_monitors/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [normalize_and_overlap, reserve_refuses_open_db, claim_refuses_reserved,
     sibling_paths_ok, docdb_data_dir_refused, closed_db_remembered,
     delete_refused_in_reserved, delete_keeps_claim, restore_closed_records,
     restore_into_reserved, branch_into_reserved, registry_restart,
     owner_exit_frees, static_reservation, registry_replaced_at_claim_boundary,
     registry_replaced_before_grant, registry_replaced_after_open, registry_unresponsive,
     late_reclaim_keeps_live_writer, refused_reclaim_closes_writer, forgotten_bounded,
     watched_reservation_monitors].

init_per_suite(Config) ->
    _ = application:load(barrel_docdb),
    ok = application:set_env(barrel_docdb, data_dir,
                             filename:join(?config(priv_dir, Config), "default")),
    {ok, _} = application:ensure_all_started(barrel_docdb),
    Config.

end_per_suite(_Config) ->
    _ = application:stop(barrel_docdb),
    ok.

%% Cases that kill the registry start from a fresh docdb, so the kills
%% of one case never add up to the supervisor's restart limit.
-define(KILLS_REGISTRY, [registry_restart, registry_replaced_at_claim_boundary,
                         registry_replaced_before_grant, registry_replaced_after_open,
                         late_reclaim_keeps_live_writer, refused_reclaim_closes_writer]).

init_per_testcase(Case, Config) ->
    _ = lists:member(Case, ?KILLS_REGISTRY) andalso begin
        ok = application:stop(barrel_docdb),
        {ok, _} = application:ensure_all_started(barrel_docdb)
    end,
    Dir = filename:join(?config(priv_dir, Config), atom_to_list(Case)),
    ok = filelib:ensure_path(Dir),
    [{dir, Dir} | Config].

end_per_testcase(_Case, _Config) ->
    meck:unload(),
    [barrel_docdb:delete_db(N) || N <- barrel_docdb:list_dbs(), not is_internal(N)],
    ok.

is_internal(<<"_", _/binary>>) -> true;
is_internal(_) -> false.

%%====================================================================
%% Cases
%%====================================================================

normalize_and_overlap(_Config) ->
    N = fun barrel_docdb_paths:normalize/1,
    ?assertEqual(N("/a/b"), N("/a/./c/../b")),
    ?assert(barrel_docdb_paths:overlaps(N("/d/design"), N("/d/design/x"))),
    ?assert(barrel_docdb_paths:overlaps(N("/d"), N("/d/design"))),
    ?assertNot(barrel_docdb_paths:overlaps(N("/d/design"), N("/d/designs"))),
    ?assertNot(barrel_docdb_paths:overlaps(N("/d/a"), N("/d/b"))).

%% A database first: its path, a directory containing it and one inside
%% it cannot be reserved.
reserve_refuses_open_db(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"held">>, #{data_dir => Dir}),
    Path = filename:join(Dir, "held"),
    {error, {path_in_use, {db, <<"held">>}}} = barrel_docdb:reserve_path(Path),
    {error, {path_in_use, _}} = barrel_docdb:reserve_path(Dir),
    {error, {path_in_use, _}} = barrel_docdb:reserve_path(filename:join(Path, "inner")).

%% A reservation first: no database opens at, above or under it.
claim_refuses_reserved(Config) ->
    Dir = ?config(dir, Config),
    Root = filename:join(Dir, "root"),
    ok = barrel_docdb:reserve_path(Root),
    {error, {reserved_path, _}} = barrel_docdb:create_db(<<"root">>, #{data_dir => Dir}),
    {error, {reserved_path, _}} = barrel_docdb:create_db(<<"x">>, #{data_dir => Root}),
    {error, {reserved_path, _}} =
        barrel_docdb:create_db(<<"y">>, #{data_dir => filename:join(Root, "sub")}),
    ?assertEqual({ok, []}, file:list_dir(Dir)),
    ok = barrel_docdb:release_path(Root).

%% The remembered data_dir is a parent: databases next to the root are
%% not refused, and the root can be reserved next to them.
sibling_paths_ok(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"other">>, #{data_dir => Dir}),
    ok = barrel_docdb:close_db(<<"other">>),
    ok = barrel_docdb:reserve_path(filename:join(Dir, "root")),
    {ok, _} = barrel_docdb:create_db(<<"another">>, #{data_dir => Dir}),
    ok = barrel_docdb:release_path(filename:join(Dir, "root")).

docdb_data_dir_refused(_Config) ->
    {ok, Default} = application:get_env(barrel_docdb, data_dir),
    {error, {path_in_use, {db_data_dir, _}}} =
        barrel_docdb:reserve_path(filename:join(Default, "design")),
    {error, {path_in_use, {db_data_dir, _}}} =
        barrel_docdb:reserve_path(filename:dirname(Default)).

%% A closed database with a remembered data_dir keeps its path until it
%% is deleted.
closed_db_remembered(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"shut">>, #{data_dir => Dir}),
    ok = barrel_docdb:close_db(<<"shut">>),
    Path = filename:join(Dir, "shut"),
    {error, {path_in_use, {closed_db, <<"shut">>}}} = barrel_docdb:reserve_path(Path),
    ok = barrel_docdb:delete_db(<<"shut">>),
    ok = barrel_docdb:reserve_path(Path),
    ok = barrel_docdb:release_path(Path).

%% delete_db never removes a reserved directory, located by option.
delete_refused_in_reserved(Config) ->
    Dir = ?config(dir, Config),
    Root = filename:join(Dir, "root"),
    ok = file:make_dir(Root),
    ok = file:write_file(filename:join(Root, "keep"), <<"x">>),
    ok = barrel_docdb:reserve_path(Root),
    {error, {reserved_path, _}} = barrel_docdb:delete_db(<<"root">>, #{data_dir => Dir}),
    {ok, <<"x">>} = file:read_file(filename:join(Root, "keep")),
    ok = barrel_docdb:release_path(Root).

%% The claim is held while the files are removed.
delete_keeps_claim(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"going">>, #{data_dir => Dir}),
    Path = filename:join(Dir, "going"),
    Self = self(),
    ok = meck:new(barrel_docdb_paths, [passthrough]),
    ok = meck:expect(barrel_docdb_paths, check, fun(Ref) ->
        Self ! {checking, self()},
        receive go -> meck:passthrough([Ref]) end
    end),
    Deleter = spawn_link(fun() -> Self ! {deleted, barrel_docdb:delete_db(<<"going">>)} end),
    receive {checking, Deleter} -> ok after 5000 -> error(no_delete) end,
    {error, {path_in_use, {delete, <<"going">>}}} = barrel_docdb:reserve_path(Path),
    Deleter ! go,
    receive {deleted, ok} -> ok after 5000 -> error(not_deleted) end,
    ?assertNot(filelib:is_dir(Path)),
    meck:unload(barrel_docdb_paths),
    ok = barrel_docdb:reserve_path(Path),
    ok = barrel_docdb:release_path(Path).

%% restore(open => false) leaves a closed database that owns its path,
%% also after docdb restarts.
restore_closed_records(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"src">>, #{data_dir => Dir}),
    {ok, _} = barrel_docdb:put_doc(<<"src">>, #{<<"id">> => <<"a">>}),
    Backup = filename:join(Dir, "backup"),
    {ok, _} = barrel_docdb:backup_db(<<"src">>, Backup),
    Into = filename:join(Dir, "restored"),
    {ok, DbPath} = barrel_db_backup:restore(Backup, <<"copy">>,
                                            #{data_dir => Into, open => false}),
    {error, {path_in_use, {closed_db, <<"copy">>}}} = barrel_docdb:reserve_path(DbPath),
    ok = application:stop(barrel_docdb),
    {ok, _} = application:ensure_all_started(barrel_docdb),
    {error, {path_in_use, {closed_db, <<"copy">>}}} = barrel_docdb:reserve_path(DbPath),
    ok = barrel_docdb:delete_db(<<"copy">>).

restore_into_reserved(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"src2">>, #{data_dir => Dir}),
    Backup = filename:join(Dir, "backup"),
    {ok, _} = barrel_docdb:backup_db(<<"src2">>, Backup),
    Root = filename:join(Dir, "root"),
    ok = file:make_dir(Root),
    ok = file:write_file(filename:join(Root, "keep"), <<"x">>),
    ok = barrel_docdb:reserve_path(Root),
    {error, {reserved_path, _}} =
        barrel_db_backup:restore(Backup, <<"copy2">>, #{data_dir => Root, open => false}),
    {error, {reserved_path, _}} =
        barrel_db_backup:restore(Backup, <<"root">>, #{data_dir => Dir, open => false}),
    ?assertEqual({ok, ["keep"]}, file:list_dir(Root)),
    ok = barrel_docdb:release_path(Root).

branch_into_reserved(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"trunk">>, #{data_dir => Dir}),
    Root = filename:join(Dir, "root"),
    ok = barrel_docdb:reserve_path(Root),
    {error, {reserved_path, _}} =
        barrel_docdb:branch_db(<<"trunk">>, <<"twig">>, #{data_dir => Root}),
    ?assertNot(filelib:is_file(filename:join(Root, "twig"))),
    ok = barrel_docdb:release_path(Root).

%% After its restart the registry knows the running and the closed
%% databases again before it grants a reservation.
registry_restart(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"live">>, #{data_dir => Dir}),
    {ok, _} = barrel_docdb:create_db(<<"asleep">>, #{data_dir => Dir}),
    ok = barrel_docdb:close_db(<<"asleep">>),
    Old = whereis(barrel_docdb_paths),
    exit(Old, kill),
    ok = wait_for(fun() -> is_pid(whereis(barrel_docdb_paths))
                               andalso whereis(barrel_docdb_paths) =/= Old end),
    {error, {path_in_use, {db, <<"live">>}}} =
        barrel_docdb:reserve_path(filename:join(Dir, "live")),
    {error, {path_in_use, {closed_db, <<"asleep">>}}} =
        barrel_docdb:reserve_path(filename:join(Dir, "asleep")),
    {ok, _} = barrel_docdb:put_doc(<<"live">>, #{<<"id">> => <<"b">>}).

owner_exit_frees(Config) ->
    Root = filename:join(?config(dir, Config), "root"),
    Self = self(),
    Owner = spawn(fun() -> Self ! {reserved, barrel_docdb:reserve_path(Root)},
                           receive stop -> ok end end),
    receive {reserved, ok} -> ok end,
    {error, {reserved_path, _}} = barrel_docdb:create_db(<<"x">>, #{data_dir => Root}),
    Owner ! stop,
    ok = wait_for(fun() ->
        not lists:member(Root, maps:get(reserved, barrel_docdb_paths:info()))
    end),
    {ok, _} = barrel_docdb:create_db(<<"x">>, #{data_dir => Root}).

%% The app env reservation holds from the start, and reserving it again
%% at run time succeeds.
static_reservation(Config) ->
    Root = filename:join(?config(dir, Config), "root"),
    ok = application:stop(barrel_docdb),
    ok = application:set_env(barrel_docdb, reserved_paths, [Root]),
    try
        {ok, _} = application:ensure_all_started(barrel_docdb),
        {error, {reserved_path, _}} =
            barrel_docdb:create_db(<<"x">>, #{data_dir => Root}),
        ok = barrel_docdb:reserve_path(Root)
    after
        ok = application:stop(barrel_docdb),
        ok = application:unset_env(barrel_docdb, reserved_paths),
        {ok, _} = application:ensure_all_started(barrel_docdb)
    end.

%% The registry is replaced after it granted the writer's claim and
%% before the claim returned to the writer: where c2b75fa had not yet
%% monitored the registry. The writer must claim again at the new one.
registry_replaced_at_claim_boundary(Config) ->
    Dir = ?config(dir, Config),
    Self = self(),
    %% only the first claim stops at the barrier; the reclaim passes
    Once = atomics:new(1, []),
    ok = meck:new(barrel_docdb_paths_client, [passthrough]),
    ok = meck:expect(barrel_docdb_paths_client, claim_watched, fun(P, L, T) ->
        R = meck:passthrough([P, L, T]),
        case L =:= {db, <<"bnd">>} andalso atomics:compare_exchange(Once, 1, 0, 1) =:= ok of
            true ->
                Self ! {granted, self(), whereis(barrel_docdb_paths)},
                receive go -> ok end;
            false -> ok
        end,
        R
    end),
    _ = spawn(fun() -> Self ! {created, barrel_docdb:create_db(<<"bnd">>, #{data_dir => Dir})} end),
    {Writer, Old} = receive {granted, W, G} -> {W, G} after 10000 -> error(no_grant) end,
    exit(Old, kill),
    ok = wait_for(fun() -> new_registry(Old) end),
    Writer ! go,
    receive {created, {ok, _}} -> ok after 10000 -> error(not_created) end,
    meck:unload(barrel_docdb_paths_client),
    ok = recovered(<<"bnd">>, filename:join(Dir, "bnd"), Config).

%% The registry dies with the claim still queued: the call fails and the
%% writer claims at the new registry within its budget.
registry_replaced_before_grant(Config) ->
    Dir = ?config(dir, Config),
    Old = whereis(barrel_docdb_paths),
    ok = sys:suspend(Old),
    Self = self(),
    _ = spawn(fun() -> Self ! {created, barrel_docdb:create_db(<<"early">>, #{data_dir => Dir})} end),
    ok = wait_for(fun() -> queued_claim(Old, <<"early">>) end),
    exit(Old, kill),
    receive {created, {ok, _}} -> ok after 10000 -> error(not_created) end,
    ok = recovered(<<"early">>, filename:join(Dir, "early"), Config).

registry_replaced_after_open(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"later">>, #{data_dir => Dir}),
    Old = whereis(barrel_docdb_paths),
    exit(Old, kill),
    ok = wait_for(fun() -> new_registry(Old) end),
    ok = recovered(<<"later">>, filename:join(Dir, "later"), Config),
    {ok, _} = barrel_docdb:put_doc(<<"later">>, #{<<"id">> => <<"w">>}).

%% A registry that stays alive and does not answer: a database start
%% fails within its budget and a watched reservation within its timeout,
%% and neither leaves anything behind once the registry answers again.
registry_unresponsive(Config) ->
    Dir = ?config(dir, Config),
    Reg = whereis(barrel_docdb_paths),
    Path = filename:join(Dir, "unrelated"),
    ok = sys:suspend(Reg),
    Self = self(),
    T0 = erlang:monotonic_time(millisecond),
    _ = spawn(fun() -> Self ! {created, barrel_docdb:create_db(<<"mute">>, #{data_dir => Dir})} end),
    {error, registry_unavailable} = barrel_docdb:reserve_path_watched(Path, 300),
    T1 = erlang:monotonic_time(millisecond),
    ?assert(T1 - T0 < 2000),
    Created = receive {created, C} -> C after 10000 -> error(create_hung) end,
    ?assertEqual({error, paths_registry_unavailable}, Created),
    ok = sys:resume(Reg),
    ok = wait_for(fun() ->
        #{claims := Claims, reserved := Reserved} = barrel_docdb_paths:info(),
        not lists:keymember({db, <<"mute">>}, 2, Claims)
            andalso not lists:member(Path, Reserved)
    end),
    #{waiting := []} = sys:get_state(Reg),
    {ok, Watch} = barrel_docdb:reserve_path_watched(Path),
    ok = barrel_docdb:release_path_watched(Path, Watch),
    {ok, _} = barrel_docdb:create_db(<<"mute">>, #{data_dir => Dir}).

%% A running writer's reclaim times out at a registry that answers late.
%% The late grant is kept, so an overlapping reservation queued behind it
%% is refused, and the writer's retry gets the same claim.
late_reclaim_keeps_live_writer(Config) ->
    Dir = ?config(dir, Config),
    {ok, Writer} = barrel_docdb:create_db(<<"slow">>, #{data_dir => Dir}),
    ok = sys:suspend(Writer),
    Old = whereis(barrel_docdb_paths),
    exit(Old, kill),
    ok = wait_for(fun() -> new_registry(Old) end),
    New = whereis(barrel_docdb_paths),
    ok = sys:suspend(New),
    ok = sys:resume(Writer),
    ok = wait_for(fun() -> queued_claim(New, <<"slow">>) end),
    %% the first attempt timed out and the writer runs on unclaimed
    ok = wait_for(fun() -> paths_watch(Writer) =:= undefined andalso
                               length(queued_claims(New, <<"slow">>)) >= 2 end),
    Self = self(),
    _ = spawn(fun() ->
        Self ! {reserved, barrel_docdb:reserve_path(filename:join(Dir, "slow"))}
    end),
    ok = wait_for(fun() -> queued_reserve(New) end),
    ok = sys:resume(New),
    {error, {path_in_use, {db, <<"slow">>}}} =
        receive {reserved, R} -> R after 10000 -> error(no_answer) end,
    ok = wait_for(fun() -> is_reference(paths_watch(Writer)) end),
    #{claims := Claims} = barrel_docdb_paths:info(),
    ?assertEqual(1, length([L || {_, L} <- Claims, L =:= {db, <<"slow">>}])),
    {ok, _} = barrel_docdb:put_doc(<<"slow">>, #{<<"id">> => <<"w">>}).

%% A static reservation now covers a running database: its reclaim is
%% refused, it closes its store and exits, and only its exit settles
%% the registry. The database's data_dir is outside docdb's default
%% root, which a static reservation may not overlap.
refused_reclaim_closes_writer(Config) ->
    Custom = filename:join(?config(dir, Config), "custom"),
    {ok, Writer} = barrel_docdb:create_db(<<"covered">>, #{data_dir => Custom}),
    DbPath = filename:join(Custom, "covered"),
    Mon = erlang:monitor(process, Writer),
    ok = application:set_env(barrel_docdb, reserved_paths, [DbPath]),
    try
        Old = whereis(barrel_docdb_paths),
        exit(Old, kill),
        receive {'DOWN', Mon, process, Writer, Why} ->
            ?assertMatch({shutdown, {reserved_path, _}}, Why)
        after 10000 -> error(writer_kept_running)
        end,
        ?assertEqual({error, not_found}, barrel_docdb:db_pid(<<"covered">>)),
        %% its store is closed: every RocksDB under it opens again
        Locks = filelib:wildcard(filename:join(DbPath, "**/LOCK")),
        ?assertNotEqual([], Locks),
        [ok = reopen(filename:dirname(L)) || L <- Locks],
        %% the closed-directory load runs at the first reservation
        ok = barrel_docdb:reserve_path(filename:join(?config(dir, Config), "trigger")),
        ok = wait_for(fun() -> maps:get(ready, barrel_docdb_paths:info()) end),
        #{claims := Claims} = barrel_docdb_paths:info(),
        ?assertNot(lists:keymember({db, <<"covered">>}, 2, Claims)),
        ?assertEqual(#{}, maps:get(pending, sys:get_state(barrel_docdb_paths))),
        {error, {reserved_path, _}} = barrel_docdb:create_db(<<"covered">>, #{data_dir => Custom})
    after
        ok = application:unset_env(barrel_docdb, reserved_paths),
        Reg = whereis(barrel_docdb_paths),
        exit(Reg, kill),
        ok = wait_for(fun() -> new_registry(Reg) end),
        _ = barrel_docdb:delete_db(<<"covered">>)
    end.

%% Forgotten names are kept only while a closed-directory load is
%% running, and the load's result clears them.
forgotten_bounded(_Config) ->
    Reg = whereis(barrel_docdb_paths),
    Dummy = spawn(fun() -> receive stop -> ok end end),
    _ = sys:replace_state(Reg, fun(S) -> S#{closed_state := loading, loader := Dummy} end),
    ok = barrel_docdb_paths:forget(<<"stale">>),
    #{forgotten := #{<<"stale">> := true}} = sys:get_state(Reg),
    Reg ! {closed_dirs, [{<<"stale">>, "/nowhere/stale"}]},
    #{forgotten := F0, closed := Closed, closed_state := loaded} = sys:get_state(Reg),
    ?assertEqual(#{}, F0),
    ?assertNot(maps:is_key(<<"stale">>, Closed)),
    [ok = barrel_docdb_paths:forget(<<"gone", (integer_to_binary(I))/binary>>)
     || I <- lists:seq(1, 50)],
    ?assertEqual(#{}, maps:get(forgotten, sys:get_state(Reg))),
    Dummy ! stop.

%% A watched reservation leaves no monitor behind when refused or
%% released, and reports who holds it.
watched_reservation_monitors(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"near">>, #{data_dir => Dir}),
    Monitors = fun() -> {monitors, M} = process_info(self(), monitors), length(M) end,
    Base = Monitors(),
    {error, {path_in_use, _}} = barrel_docdb:reserve_path_watched(filename:join(Dir, "near")),
    ?assertEqual(Base, Monitors()),
    Root = filename:join(Dir, "root"),
    {ok, Watch} = barrel_docdb:reserve_path_watched(Root),
    ?assertEqual(Base + 1, Monitors()),
    Self = self(),
    ?assertEqual({ok, Self}, barrel_docdb:path_reservation(Root)),
    ok = barrel_docdb:release_path_watched(Root, Watch),
    ?assertEqual(Base, Monitors()),
    ?assertEqual(none, barrel_docdb:path_reservation(Root)).

%% The writer claims again, reservations overlapping it are refused,
%% and an unrelated one completes.
recovered(Name, DbPath, Config) ->
    ok = wait_for(fun() ->
        #{claims := Claims} = barrel_docdb_paths:info(),
        lists:keymember({db, Name}, 2, Claims)
    end),
    {ok, Writer} = barrel_docdb:db_pid(Name),
    {error, {path_in_use, _}} = barrel_docdb:reserve_path(DbPath),
    Self = self(),
    Unrelated = filename:join(?config(dir, Config), "unrelated"),
    _ = spawn(fun() -> Self ! {unrelated, barrel_docdb:reserve_path(Unrelated)} end),
    ok = receive {unrelated, R} -> R after 5000 -> error(unrelated_reservation_blocked) end,
    Pending = maps:get(pending, sys:get_state(barrel_docdb_paths)),
    ?assertNot(is_map(Pending) andalso maps:is_key(Writer, Pending)),
    ok.

%% Open a RocksDB directory with all its column families, then close it:
%% only possible once its owner released the lock.
reopen(Dir) ->
    {ok, CFs} = rocksdb:list_column_families(Dir, []),
    {ok, H, _} = rocksdb:open(Dir, [], [{C, []} || C <- CFs]),
    ok = rocksdb:close(H).

new_registry(Old) ->
    case whereis(barrel_docdb_paths) of
        P when is_pid(P) -> P =/= Old;
        _ -> false
    end.

queued_claims(Reg, Name) ->
    {messages, Msgs} = process_info(Reg, messages),
    [M || {'$gen_call', _, {claim, _, {db, N}, _}} = M <- Msgs, N =:= Name].

queued_claim(Reg, Name) ->
    queued_claims(Reg, Name) =/= [].

queued_reserve(Reg) ->
    {messages, Msgs} = process_info(Reg, messages),
    lists:any(fun({'$gen_call', _, {reserve, _, _}}) -> true; (_) -> false end, Msgs).

%% The record field holding the writer's watch.
paths_watch(Writer) ->
    State = sys:get_state(Writer),
    element(tuple_size(State) - 1, State).

wait_for(Fun) ->
    wait_for(Fun, 200).

wait_for(_Fun, 0) -> {error, timeout};
wait_for(Fun, N) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(25), wait_for(Fun, N - 1)
    end.
