%% Recovery: an indexer crash just before or just after a publication
%% batch, an application restart, a database recreated under the same
%% name, and restores and branches (new instance ids). Each recovered
%% index must equal a clean recomputation.
-module(barrel_design_recovery_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([crash_before_publication/1, crash_after_publication/1, app_restart_resumes/1,
         same_name_recreation/1, restore_rebuilds/1, branch_indexes_itself/1,
         restart_race/1, restart_race_rebind/1, dies_during_set_definition/1,
         slow_view_during_upgrade/1, removed_while_restart_pending/1,
         removed_by_upgrade_while_restart_pending/1, reconnect_cadence/1,
         missing_db_workers_detach/1, close_reopen_resumes/1, close_during_reconcile/1,
         close_during_reconcile_call/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [invoice/5, all_rows/2, recompute/2, recompute/3,
                                  normalized_view/2, wait_caught_up/2, guest_calls/0,
                                  guest/1, wait_until/2]).

-define(V, {<<"ar">>, <<"open">>}).
-define(SELECT, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>).

all() ->
    [crash_before_publication, crash_after_publication, app_restart_resumes,
     same_name_recreation, restore_rebuilds, branch_indexes_itself, restart_race,
     restart_race_rebind, dies_during_set_definition, slow_view_during_upgrade,
     removed_while_restart_pending, removed_by_upgrade_while_restart_pending,
     reconnect_cadence, missing_db_workers_detach, close_reopen_resumes,
     close_during_reconcile, close_during_reconcile_call].

init_per_suite(Config) ->
    ok = barrel_design_test_util:start(Config),
    Config.

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(Case, Config) ->
    Db = <<"rc_", (atom_to_binary(Case))/binary>>,
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    [{db, Db} | Config].

end_per_testcase(_Case, Config) ->
    _ = meck:unload(),
    [application:unset_env(barrel_design, K) || K <- [view_restart_ms, view_call_timeout_ms,
                                                      detach_ms]],
    Db = ?config(db, Config),
    _ = barrel_design:uninstall(Db, <<"ar">>),
    _ = barrel_docdb:delete_db(Db),
    ok.

design() ->
    barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
        select => ?SELECT,
        key => [#{path => [<<"customer">>], type => text, category => true},
                #{path => [<<"due_on">>], type => text}],
        value => #{sum => [<<"line_cents">>]}, reduce => '_sum'}}).

wasm_design(Digest) ->
    barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
        select => ?SELECT,
        map => #{module => Digest, fields => [{[<<"customer">>], text}, {[<<"due_on">>], text},
                                              {[<<"line_cents">>], {array, i64}}]},
        key => [#{type => text, category => true}, #{type => text}],
        value => #{type => i64}, reduce => '_sum'}}).

inv(I) ->
    invoice(integer_to_binary(I), lists:nth(1 + I rem 3, [<<"Ada">>, <<"Bea">>, <<"Cy">>]),
            <<"open">>, iolist_to_binary(io_lib:format("2026-12-~2..0B", [1 + I rem 28])),
            [I, 1]).

seed(Db, From, To) ->
    [{ok, _} = barrel_docdb:put_doc(Db, inv(I)) || I <- lists:seq(From, To)],
    ok.

check(Db) ->
    ok = wait_caught_up(Db, ?V),
    {ok, Got} = all_rows(Db, ?V),
    ?assertEqual(recompute(Db, normalized_view(design(), <<"open">>)), Got),
    Got.

%%====================================================================
%% Cases
%%====================================================================

crash_before_publication(Config) ->
    crash_at_batch(?config(db, Config), before).

crash_after_publication(Config) ->
    crash_at_batch(?config(db, Config), 'after').

%% The third publication batch of the first build fails, before or after
%% it reaches the store. The indexer is restarted and replays from its
%% durable checkpoint.
crash_at_batch(Db, When) ->
    seed(Db, 1, 300),
    Count = counters:new(1, []),
    ok = meck:new(barrel_design_store, [passthrough, no_link]),
    ok = meck:expect(barrel_design_store, write, fun(Store, Ops) ->
        Rows = [K || {put, <<"r", _/binary>> = K, _} <- Ops],
        case Rows of
            [] -> meck:passthrough([Store, Ops]);
            _ ->
                counters:add(Count, 1, 1),
                case {counters:get(Count, 1), When} of
                    {3, before} -> exit(injected_crash);
                    {3, 'after'} -> ok = meck:passthrough([Store, Ops]), exit(injected_crash);
                    _ -> meck:passthrough([Store, Ops])
                end
        end
    end),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    ok = wait_until(fun() -> counters:get(Count, 1) > 4 end, 20000),
    ?assertEqual(300, length(check(Db))).

%% Stopped, then started again: views resume from their checkpoints
%% (only the documents written meanwhile are mapped) without a reader.
app_restart_resumes(Config) ->
    Db = ?config(db, Config),
    Wasm = guest("open_by_customer.wasm"),
    D = crypto:hash(sha256, Wasm),
    seed(Db, 1, 50),
    {ok, _} = barrel_design:install(Db, wasm_design(D), #{D => Wasm}),
    check(Db),
    ok = application:stop(barrel_design),
    seed(Db, 51, 60),
    {ok, _} = application:ensure_all_started(barrel_design),
    Calls0 = guest_calls(),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =/= {error, not_found} end, 5000),
    check(Db),
    ?assertEqual(10, guest_calls() - Calls0).

%% A database deleted and recreated under the same name starts without
%% designs: the old rows are never served and their directory goes.
same_name_recreation(Config) ->
    Db = ?config(db, Config),
    seed(Db, 1, 20),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    {ok, #{checkpoint := #{instance_id := Old}}} = barrel_design:status(Db, ?V),
    ok = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    seed(Db, 100, 104),
    %% the old instance's rows go with their directory
    ok = wait_until(fun() -> not filelib:is_dir(barrel_design_store:db_dir(Db)) end, 10000),
    {error, {unknown_view, _, _}} = barrel_design:query(Db, ?V, #{}),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    ?assertEqual(5, length(check(Db))),
    {ok, #{checkpoint := #{instance_id := New}}} = barrel_design:status(Db, ?V),
    ?assertNotEqual(Old, New).

%% A restore is a new instance: the view is rebuilt over the restored
%% documents.
restore_rebuilds(Config) ->
    Db = ?config(db, Config),
    seed(Db, 1, 30),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    {ok, #{checkpoint := #{instance_id := Old}}} = barrel_design:status(Db, ?V),
    Dir = filename:join(?config(priv_dir, Config), "backup"),
    {ok, _} = barrel_docdb:backup_db(Db, Dir),
    seed(Db, 31, 35),
    ok = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:restore_db(Dir, Db),
    ok = wait_until(fun() ->
        case barrel_design:status(Db, ?V) of
            {ok, #{checkpoint := #{instance_id := I}}} -> I =/= Old;
            _ -> false
        end
    end, 10000),
    ?assertEqual(30, length(check(Db))).

%% A branch is its own database: it is attached on first use and builds
%% its own index over its documents.
branch_indexes_itself(Config) ->
    Db = ?config(db, Config),
    seed(Db, 1, 12),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    Branch = <<Db/binary, "_br">>,
    _ = barrel_docdb:delete_db(Branch),
    {ok, _} = barrel_docdb:branch_db(Db, Branch, #{}),
    try
        {ok, _} = barrel_docdb:put_doc(Branch, inv(500)),
        {ok, _} = barrel_design:refresh(Branch, ?V, #{timeout_ms => 10000}),
        {ok, Rows} = all_rows(Branch, ?V),
        ?assertEqual(recompute(Branch, normalized_view(design(), <<"open">>)), Rows),
        ?assertEqual(13, length(Rows)),
        %% the source is untouched
        ?assertEqual(12, length(check(Db)))
    after
        _ = barrel_design:uninstall(Branch, <<"ar">>),
        _ = barrel_docdb:delete_db(Branch)
    end.

%%====================================================================
%% One writer per view
%%====================================================================

design_v2() ->
    barrel_design_test_util:design(<<"ar">>, 2, #{<<"open">> => #{
        select => ?SELECT,
        key => [#{path => [<<"customer">>], type => text, category => true}],
        value => #{sum => [<<"line_cents">>]}, reduce => '_sum'}}).

check_v2(Db) ->
    ok = wait_caught_up(Db, ?V),
    {ok, Got} = all_rows(Db, ?V),
    ?assertEqual(recompute(Db, normalized_view(design_v2(), <<"open">>)), Got),
    Got.

%% Every live indexer of the view, found by process, not by registry.
view_workers(Db) ->
    Vid = barrel_design_index:view_id(<<"ar">>, <<"open">>),
    [P || P <- processes(),
          proc_lib:translate_initial_call(P) =:= {barrel_design_view, init, 1},
          try sys:get_state(P, 1000) of
              #{db := Db, vid := Vid} -> true;
              _ -> false
          catch
              _:_ -> false
          end].

one_writer(Db) ->
    [W] = view_workers(Db),
    {ok, #{views := #{?V := #{pid := W}}}} = barrel_design_dbs:lookup(Db),
    W.

worker(Db) ->
    {ok, #{pid := W}} = barrel_design_dbs:lookup(Db),
    W.

view_pid(Db) ->
    {ok, #{views := #{?V := #{pid := P}}}} = barrel_design_dbs:lookup(Db),
    P.

%% Kill the view and return the restart its database process scheduled.
kill_view_pending_restart(Db) ->
    P = view_pid(Db),
    W = worker(Db),
    exit(P, crash),
    ok = wait_until(fun() -> maps:is_key(?V, maps:get(restarts, sys:get_state(W))) end, 5000),
    #{restarts := #{?V := Ref}} = sys:get_state(W),
    %% readers stop seeing the dead indexer at once
    {ok, #{views := Vs}} = barrel_design_dbs:lookup(Db),
    ?assertNot(maps:is_key(?V, Vs)),
    {P, W, Ref}.

all_dead(Pids) ->
    ok = wait_until(fun() -> not lists:any(fun erlang:is_process_alive/1, Pids) end, 5000).

%% The delayed restart of a dead indexer arrives after an upgrade already
%% started its replacement: it is dropped, and one writer remains.
restart_race(Config) ->
    Db = ?config(db, Config),
    ok = application:set_env(barrel_design, view_restart_ms, 600000),
    seed(Db, 1, 20),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    {P1, W, Ref} = kill_view_pending_restart(Db),
    {ok, _} = barrel_design:install(Db, design_v2(), #{}),
    W ! {restart, ?V, Ref},
    _ = sys:get_state(W),
    P2 = one_writer(Db),
    seed(Db, 21, 30),
    check_v2(Db),
    ?assertEqual(P2, one_writer(Db)),
    ok = barrel_design:uninstall(Db, <<"ar">>),
    all_dead([P1, P2]).

%% The same across a database close and reopen before the stale restart
%% arrives.
restart_race_rebind(Config) ->
    Db = ?config(db, Config),
    ok = application:set_env(barrel_design, view_restart_ms, 600000),
    seed(Db, 1, 20),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    {P1, W, Ref} = kill_view_pending_restart(Db),
    ok = barrel_docdb:close_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    ok = wait_until(fun() ->
        case barrel_design_dbs:lookup(Db) of
            {ok, #{views := #{?V := _}}} -> true;
            _ -> false
        end
    end, 10000),
    W ! {restart, ?V, Ref},
    _ = sys:get_state(W),
    P2 = one_writer(Db),
    seed(Db, 21, 30),
    ?assertEqual(30, length(check(Db))),
    ?assertEqual(P2, one_writer(Db)),
    ok = barrel_design:uninstall(Db, <<"ar">>),
    all_dead([P1, P2]).

%% The indexer dies while its database process waits on set_definition:
%% the replacement starts only once it is gone.
dies_during_set_definition(Config) ->
    Db = ?config(db, Config),
    seed(Db, 1, 20),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    P1 = view_pid(Db),
    ok = sys:suspend(P1),
    Self = self(),
    _ = spawn(fun() -> Self ! {installed, barrel_design:install(Db, design_v2(), #{})} end),
    ok = wait_until(fun() -> queued_set_definition(P1) end, 5000),
    exit(P1, kill),
    {ok, _} = receive {installed, R} -> R after 20000 -> error(install_hung) end,
    P2 = one_writer(Db),
    ?assertNotEqual(P1, P2),
    check_v2(Db),
    ok = barrel_design:uninstall(Db, <<"ar">>),
    all_dead([P1, P2]).

%% The indexer stays alive past the call deadline: it is stopped and
%% gone before its replacement starts, so it never applies the queued
%% definition beside it.
slow_view_during_upgrade(Config) ->
    Db = ?config(db, Config),
    ok = application:set_env(barrel_design, view_call_timeout_ms, 200),
    seed(Db, 1, 20),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    P1 = view_pid(Db),
    ok = sys:suspend(P1),
    {ok, _} = barrel_design:install(Db, design_v2(), #{}),
    _ = is_process_alive(P1) andalso sys:resume(P1),
    ?assertNot(is_process_alive(P1)),
    P2 = one_writer(Db),
    {ok, #{signature := Sig}} = barrel_design:status(Db, ?V),
    Want = binary:encode_hex(barrel_design_manifest:signature(
                                 normalized_view(design_v2(), <<"open">>)), lowercase),
    ?assertEqual(Want, Sig),
    seed(Db, 21, 25),
    check_v2(Db),
    ?assertEqual(P2, one_writer(Db)).

queued_set_definition(Pid) ->
    {messages, Msgs} = process_info(Pid, messages),
    lists:any(fun({'$gen_call', _, {set_definition, _, _, _}}) -> true; (_) -> false end, Msgs).

%% Keys of every generation of the view, and its state record.
view_keys(Db) ->
    {ok, #{store := Store}} = barrel_design_dbs:lookup(Db),
    Vid = barrel_design_index:view_id(<<"ar">>, <<"open">>),
    Rows = lists:sum([barrel_design_store:fold(Store, P, barrel_design_key:after_prefix(P),
                                               fun(_, _, N) -> {ok, N + 1} end, 0, undefined)
                      || T <- [<<"r">>, <<"b">>, <<"e">>], P <- [<<T/binary, Vid/binary>>]]),
    {Rows, barrel_design_index:read_state(Store, Vid)}.

%% A view uninstalled while its restart is pending: its rows and state
%% go, the restart starts nothing, and installing the name again builds
%% from the current documents.
removed_while_restart_pending(Config) ->
    Db = ?config(db, Config),
    ok = application:set_env(barrel_design, view_restart_ms, 600000),
    seed(Db, 1, 20),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    {P1, W, Ref} = kill_view_pending_restart(Db),
    ok = barrel_design:uninstall(Db, <<"ar">>),
    ?assertEqual({0, not_found}, view_keys(Db)),
    W ! {restart, ?V, Ref},
    _ = sys:get_state(W),
    ?assertEqual([], view_workers(Db)),
    seed(Db, 21, 25),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    ?assertEqual(25, length(check(Db))),
    all_dead([P1]).

%% The same when an upgrade removes the view.
removed_by_upgrade_while_restart_pending(Config) ->
    Db = ?config(db, Config),
    ok = application:set_env(barrel_design, view_restart_ms, 600000),
    Other = #{select => ?SELECT, key => #{path => [<<"customer">>], type => text},
              value => #{sum => [<<"line_cents">>]}, reduce => '_sum'},
    #{views := Open} = design(),
    Two = (design())#{views := Open#{<<"other">> => Other}},
    seed(Db, 1, 20),
    {ok, _} = barrel_design:install(Db, Two, #{}),
    check(Db),
    {P1, W, Ref} = kill_view_pending_restart(Db),
    {ok, _} = barrel_design:install(Db, (design())#{version => 2,
                                                     views => #{<<"other">> => Other}}, #{}),
    ?assertEqual({0, not_found}, view_keys(Db)),
    W ! {restart, ?V, Ref},
    _ = sys:get_state(W),
    ?assertEqual([], view_workers(Db)),
    {ok, _} = barrel_design:install(Db, (design())#{version => 3}, #{}),
    ?assertEqual(20, length(check(Db))),
    all_dead([P1]).

%%====================================================================
%% Reconnects and idle workers
%%====================================================================

%% Repeated calls for a missing database keep one reconnect timer.
reconnect_cadence(_Config) ->
    ok = application:set_env(barrel_design, detach_ms, 600000),
    Db = <<"rc_absent">>,
    [_ = barrel_design:install(Db, design(), #{}) || _ <- lists:seq(1, 50)],
    #{pids := #{Db := W}} = sys:get_state(barrel_design_dbs),
    S = trace:session_create(reconnects, self(), []),
    _ = trace:process(S, W, true, ['receive']),
    receive after 2000 -> ok end,
    _ = trace:session_destroy(S),
    N = count_opens(0),
    ct:pal("reconnect attempts in 2 s: ~p", [N]),
    ?assert(N =< 8),
    ok = barrel_design_dbs:stop(Db).

count_opens(N) ->
    receive
        {trace, _, 'receive', {open, _}} -> count_opens(N + 1);
        {trace, _, 'receive', _} -> count_opens(N)
    after 100 -> N
    end.

%% Workers for missing databases stop after detach_ms.
missing_db_workers_detach(_Config) ->
    ok = application:set_env(barrel_design, detach_ms, 300),
    Base = map_size(maps:get(pids, sys:get_state(barrel_design_dbs))),
    Names = [<<"rc_gone_", (integer_to_binary(I))/binary>> || I <- lists:seq(1, 20)],
    [_ = barrel_design:install(N, design(), #{}) || N <- Names],
    ok = wait_until(fun() ->
        map_size(maps:get(pids, sys:get_state(barrel_design_dbs))) =< Base
    end, 5000).

%% A closed and reopened database: the view resumes at its generation,
%% its checkpoint covering the earlier writes.
close_reopen_resumes(Config) ->
    Db = ?config(db, Config),
    seed(Db, 1, 20),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    {ok, #{generation := G, checkpoint := #{last_seq := Cp}}} = barrel_design:status(Db, ?V),
    ok = barrel_docdb:close_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    ok = wait_until(fun() ->
        case barrel_design:status(Db, ?V) of
            {ok, #{checkpoint := #{last_seq := C}}} -> C >= Cp;
            _ -> false
        end
    end, 10000),
    {ok, #{generation := G}} = barrel_design:status(Db, ?V),
    seed(Db, 21, 24),
    ?assertEqual(24, length(check(Db))),
    {ok, #{generation := G}} = barrel_design:status(Db, ?V).

%% The database closes between a reconcile's start and its statement read
%% (the statement poll racing a close): the database process keeps
%% running, unbinds, and serves the view again once the database reopens.
close_during_reconcile(Config) ->
    Db = ?config(db, Config),
    seed(Db, 1, 10),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    W = worker(Db),
    WMon = erlang:monitor(process, W),
    Once = atomics:new(1, []),
    ok = meck:new(barrel_design_publish, [passthrough, no_link]),
    ok = meck:expect(barrel_design_publish, statements, fun(D, P) ->
        _ = atomics:compare_exchange(Once, 1, 0, 1) =:= ok andalso barrel_docdb:close_db(D),
        meck:passthrough([D, P])
    end),
    {ok, _} = barrel_design:reconcile(Db),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =:= {error, not_found} end, 10000),
    meck:unload(barrel_design_publish),
    {ok, _} = barrel_docdb:create_db(Db),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =/= {error, not_found} end, 10000),
    seed(Db, 11, 12),
    ?assertEqual(12, length(check(Db))),
    receive {'DOWN', WMon, process, W, Why} -> ct:fail({worker_died, Why}) after 0 -> ok end,
    ?assertEqual(W, worker(Db)).

%% The same when the database stops in the middle of one of the
%% reconcile's calls to it, which then exits instead of answering.
close_during_reconcile_call(Config) ->
    Db = ?config(db, Config),
    seed(Db, 1, 10),
    {ok, _} = barrel_design:install(Db, design(), #{}),
    check(Db),
    W = worker(Db),
    WMon = erlang:monitor(process, W),
    Once = atomics:new(1, []),
    ok = meck:new(barrel_design_publish, [passthrough, no_link]),
    ok = meck:expect(barrel_design_publish, statements, fun(D, P) ->
        case atomics:compare_exchange(Once, 1, 0, 1) of
            ok ->
                {ok, Pid} = barrel_docdb:db_pid(D),
                ok = barrel_docdb:close_db(D),
                exit({normal, {gen_server, call, [Pid, {get_doc_state, <<"barrel_design:x">>}]}});
            _ ->
                meck:passthrough([D, P])
        end
    end),
    _ = barrel_design:reconcile(Db),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =:= {error, not_found} end, 10000),
    meck:unload(barrel_design_publish),
    {ok, _} = barrel_docdb:create_db(Db),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =/= {error, not_found} end, 10000),
    seed(Db, 11, 12),
    ?assertEqual(12, length(check(Db))),
    receive {'DOWN', WMon, process, W, Why} -> ct:fail({worker_died, Why}) after 0 -> ok end,
    ?assertEqual(W, worker(Db)).
