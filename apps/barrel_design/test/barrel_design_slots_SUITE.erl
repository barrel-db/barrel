%% The node-wide guest budget: with node_jobs => 1, indexing in two
%% databases and a preview never run two guest jobs at once, a preview's
%% wait for a slot counts against its deadline, and a cancelled caller
%% frees its slot only once its guest job is gone.
-module(barrel_design_slots_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([one_job_node_wide/1, four_callers/1, preview_wait_counts/1,
         cancellation_waits_for_job/1, default_is_half_the_schedulers/1,
         withdraw_at_three_points/1, bound_job_variants/1, owner_dies_with_reducer_running/1,
         owner_dies_during_drain/1, close_drains_activations/1, slot_manager_restart/1,
         manager_killed_before_bind/1, release_without_manager/1, jobs_table_settles/1,
         store_waits_for_drain/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [guest/1, invoice/5, wait_caught_up/2, wait_until/2]).

-define(V, {<<"ar">>, <<"open">>}).
-define(SELECT, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>).
-define(FIELDS, [{[<<"customer">>], text}, {[<<"due_on">>], text},
                 {[<<"line_cents">>], {array, i64}}]).

all() ->
    [one_job_node_wide, four_callers, preview_wait_counts, cancellation_waits_for_job,
     default_is_half_the_schedulers, withdraw_at_three_points, bound_job_variants,
     owner_dies_with_reducer_running, owner_dies_during_drain, close_drains_activations,
     slot_manager_restart, manager_killed_before_bind, release_without_manager,
     jobs_table_settles, store_waits_for_drain].

init_per_suite(Config) ->
    Publisher = barrel_design_test_util:self_publisher(),
    ok = barrel_design_test_util:start(Config, #{node_jobs => 1, publisher => Publisher}),
    [{publisher, Publisher} | Config].

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(_Case, Config) ->
    ok = barrel_design_slots:reset_peaks(),
    Config.

end_per_testcase(_Case, Config) ->
    ok = barrel_design_test_util:unhold(),
    ok = sys:resume(barrel_design_sup),
    ok = application:set_env(barrel_design, publisher, ?config(publisher, Config)),
    [begin
         case barrel_design:list(Db) of
             {ok, Ds} -> [barrel_design:uninstall(Db, N) || N <- maps:keys(Ds)];
             _ -> ok
         end,
         barrel_docdb:delete_db(Db)
     end || Db <- barrel_docdb:list_dbs(), Db =/= <<"_barrel_system">>],
    %% a reader a failed case left holding the only slot would block the
    %% next case: start from a fresh manager then
    case maps:get(node, barrel_design_slots:info()) of
        0 -> ok;
        _ ->
            Old = whereis(barrel_design_slots),
            exit(Old, kill),
            ok = wait_until(fun() ->
                P = whereis(barrel_design_slots), is_pid(P) andalso P =/= Old
            end, 10000)
    end.

wasm_design(Digest) ->
    barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
        select => ?SELECT, map => #{module => Digest, fields => ?FIELDS},
        key => [#{type => text, category => true}, #{type => text}],
        value => #{type => i64}, reduce => '_sum'}}).

inv(I) ->
    invoice(integer_to_binary(I), lists:nth(1 + I rem 3, [<<"Ada">>, <<"Bea">>, <<"Cy">>]),
            <<"open">>, <<"2026-12-01">>, [I, 1]).

%% Samples the slot manager until told to stop; returns the largest
%% held and running counts it saw.
sampler() ->
    Self = self(),
    spawn_link(fun() -> Self ! {sampled, sample(0, 0)} end).

sample(Held, Running) ->
    receive stop -> {Held, Running}
    after 1 ->
        #{node := N, running := R} = barrel_design_slots:info(),
        sample(max(Held, N), max(Running, R))
    end.

stop_sampler(Pid) ->
    Pid ! stop,
    receive {sampled, Max} -> Max end.

%%====================================================================
%% Cases
%%====================================================================

one_job_node_wide(_Config) ->
    Wasm = guest("open_by_customer.wasm"),
    D = crypto:hash(sha256, Wasm),
    Dbs = [<<"sl_a">>, <<"sl_b">>],
    [begin
         {ok, _} = barrel_docdb:create_db(Db),
         [{ok, _} | _] = barrel_docdb:put_docs(Db, [inv(I) || I <- lists:seq(1, 600)])
     end || Db <- Dbs],
    Sampler = sampler(),
    [{ok, _} = barrel_design:install(Db, wasm_design(D), #{D => Wasm}) || Db <- Dbs],
    View = #{select => ?SELECT, map => #{fields => ?FIELDS},
             key => [#{type => text, category => true}, #{type => text}],
             value => #{type => i64}},
    {ok, #{docs := Preview}} = barrel_design:preview({wasm, Wasm}, View,
                                                     [inv(I) || I <- lists:seq(1, 200)],
                                                     #{timeout_ms => 60000}),
    ?assertEqual(200, length([ok || #{rows := [_]} <- Preview])),
    [ok = wait_caught_up(Db, ?V) || Db <- Dbs],
    {Held, Running} = stop_sampler(Sampler),
    ?assertEqual({1, 1}, {Held, Running}),
    #{peak_used := 1, peak_running := 1} = barrel_design_slots:info(),
    Want = lists:sum([I + 1 || I <- lists:seq(1, 600)]),
    [{ok, [#{value := Want}], _} = barrel_design:query(Db, ?V, #{}) || Db <- Dbs].

%% Indexing in two databases, a read running a Wasm reducer and a
%% preview, together under node_jobs => 1: never two guest jobs at once,
%% and each finishes within its deadline.
four_callers(_Config) ->
    Wasm = guest("open_by_customer.wasm"),
    D = crypto:hash(sha256, Wasm),
    Wat = guest("reducers.wat"),
    {ok, R, _} = barrel_design:module({wat, Wat}),
    Dbs = [<<"sl_c">>, <<"sl_d">>],
    [begin
         {ok, _} = barrel_docdb:create_db(Db),
         [{ok, _} | _] = barrel_docdb:put_docs(Db, [inv(I) || I <- lists:seq(1, 400)])
     end || Db <- Dbs],
    Reads = <<"sl_reads">>,
    {ok, _} = barrel_docdb:create_db(Reads),
    [{ok, _} | _] = barrel_docdb:put_docs(Reads, [inv(I) || I <- lists:seq(1, 300)]),
    Reduced = barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
        select => ?SELECT, key => #{path => [<<"customer">>], type => text},
        value => #{path => [<<"status">>], type => text},
        reduce => #{module => R, export => <<"count">>, value => #{type => i64}}}}),
    {ok, _} = barrel_design:install(Reads, Reduced, #{R => {wat, Wat}}),
    ok = wait_caught_up(Reads, ?V),
    Sampler = sampler(),
    [{ok, _} = barrel_design:install(Db, wasm_design(D), #{D => Wasm}) || Db <- Dbs],
    Self = self(),
    Reader = spawn_link(fun() ->
        Self ! {read, barrel_design:query(Reads, ?V, #{group_level => exact, timeout_ms => 60000})}
    end),
    View = #{select => ?SELECT, map => #{fields => ?FIELDS},
             key => [#{type => text, category => true}, #{type => text}],
             value => #{type => i64}},
    {ok, [_ | _]} = barrel_design:preview({wasm, Wasm}, View, [inv(I) || I <- lists:seq(1, 100)]),
    receive {read, {ok, [_ | _], _}} -> ok after 60000 -> error({no_read, Reader}) end,
    [ok = wait_caught_up(Db, ?V) || Db <- Dbs],
    ?assertEqual({1, 1}, stop_sampler(Sampler)),
    #{peak_used := 1, peak_running := 1} = barrel_design_slots:info().

%% While the only slot is taken, a preview waits for it until its own
%% deadline and no longer.
preview_wait_counts(_Config) ->
    Wasm = guest("open_by_customer.wasm"),
    View = #{select => ?SELECT, map => #{fields => ?FIELDS},
             key => [#{type => text, category => true}, #{type => text}],
             value => #{type => i64}},
    {ok, Slot} = barrel_design_slots:try_acquire(<<"holder">>, none),
    T0 = erlang:monotonic_time(millisecond),
    {error, timeout} = barrel_design:preview({wasm, Wasm}, View, [inv(1)], #{timeout_ms => 100}),
    Waited = erlang:monotonic_time(millisecond) - T0,
    %% it gave up at its own deadline, well before the 5 s default
    ?assert(Waited >= 100),
    ?assert(Waited < 2000),
    ok = barrel_design_slots:release(Slot),
    {ok, [#{rows := [_]}]} = barrel_design:preview({wasm, Wasm}, View, [inv(1)]).

%% A preview's caller is killed during a long guest call: its slot goes
%% back only after the guest job has died.
cancellation_waits_for_job(_Config) ->
    Loop = guest("loop.wasm"),
    View = #{select => <<"SELECT * FROM db">>, map => #{fields => []},
             key => #{type => i64}, value => #{type => i64},
             limits => #{fuel => 10000000, timeout_ms => 5000}},
    Self = self(),
    Caller = spawn(fun() ->
        Self ! {result, barrel_design:preview({wasm, Loop}, View, [#{<<"id">> => <<"a">>}])}
    end),
    ok = wait_until(fun() -> maps:get(running, barrel_design_slots:info()) =:= 1 end, 5000),
    #{jobs := [{_, Job}]} = barrel_design_slots:info(),
    exit(Caller, kill),
    {ok, Slot} = barrel_design_slots:acquire(<<"next">>, erlang:monotonic_time(millisecond) + 10000),
    ?assertNot(is_process_alive(Job)),
    ok = barrel_design_slots:release(Slot),
    #{peak_used := 1, peak_running := 1} = barrel_design_slots:info().

%% Without node_jobs, half the schedulers, at least one.
default_is_half_the_schedulers(_Config) ->
    ok = application:unset_env(barrel_design, node_jobs),
    try
        ok = supervisor:terminate_child(barrel_design_sup, barrel_design_slots),
        {ok, _} = supervisor:restart_child(barrel_design_sup, barrel_design_slots),
        #{node_max := Max} = barrel_design_slots:info(),
        ?assertEqual(max(1, erlang:system_info(schedulers_online) div 2), Max)
    after
        %% a manager restart under the supervisor restarts the database
        %% processes too, so they adopt their databases again
        ok = application:set_env(barrel_design, node_jobs, 1),
        Old = whereis(barrel_design_slots),
        exit(Old, kill),
        ok = wait_until(fun() ->
            P = whereis(barrel_design_slots), is_pid(P) andalso P =/= Old
        end, 10000),
        #{node_max := 1} = barrel_design_slots:info()
    end.

%%====================================================================
%% Revocation
%%====================================================================

-define(SALES, <<"SELECT * FROM db WHERE type = 'sale'">>).

%% A view with a native map and a Wasm reducer, two values per call.
r_design(Name, Ver, Wat, Export) ->
    {ok, D, _} = barrel_design:module({wat, Wat}),
    {barrel_design_test_util:design(Name, Ver, #{<<"v">> => #{
         select => ?SALES, key => #{path => [<<"customer">>], type => text},
         value => #{path => [<<"cents">>], type => i64},
         reduce => #{module => D, export => Export, value => #{type => i64}},
         limits => #{max_reduce_values => 2}}}), #{D => {wat, Wat}}, D}.

sum_design(Name) ->
    barrel_design_test_util:design(Name, 1, #{<<"v">> => #{
        select => ?SALES, key => #{path => [<<"customer">>], type => text},
        value => #{path => [<<"cents">>], type => i64}, reduce => '_sum'}}).

reducers() -> guest("reducers.wat").

sales(Db, N) ->
    [{ok, _} | _] = barrel_docdb:put_docs(Db, [#{<<"id">> => integer_to_binary(I),
                                                <<"type">> => <<"sale">>,
                                                <<"customer">> => lists:nth(1 + I rem 2,
                                                    [<<"Ada">>, <<"Bea">>]),
                                                <<"cents">> => I} || I <- lists:seq(1, N)]),
    ok.

grouped(Db, Name) ->
    grouped(Db, Name, #{}).

grouped(Db, Name, Opts) ->
    barrel_design:query(Db, {Name, <<"v">>}, Opts#{group_level => exact, timeout_ms => 20000}).

%% A database with a published design d (its Wasm reducer, sum) and a
%% local design o read without guest code.
published_db(Db) ->
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    ok = sales(Db, 10),
    {Design, Mods, D} = r_design(<<"d">>, 1, reducers(), <<"reduce">>),
    {ok, _} = barrel_design:install(Db, Design, Mods, #{publish => true}),
    {ok, _} = barrel_design:install(Db, sum_design(<<"o">>), #{}),
    ok = wait_caught_up(Db, {<<"d">>, <<"v">>}),
    ok = wait_caught_up(Db, {<<"o">>, <<"v">>}),
    D.

reader(Fun) ->
    Self = self(),
    spawn(fun() -> Self ! {read, self(), Fun()} end).

answer(Reader) ->
    receive {read, Reader, R} -> R after 30000 -> error(no_answer) end.

in_wait_slot(Pid) ->
    case process_info(Pid, current_stacktrace) of
        {current_stacktrace, St} -> lists:keymember(barrel_design_slots, 1, St);
        undefined -> false
    end.

instantiations(D) ->
    barrel_design_test_util:trace_calls({wasm, instantiate, 3},
                                        [{[{wasm_module, D}, '_', '_'], [], []}], []).

no_jobs(Db) ->
    #{jobs := Jobs} = barrel_design_slots:info(),
    [J || {D0, J} <- Jobs, D0 =:= Db].

%% Withdrawn while a reducer read waits for the only slot, between two of
%% its reducer calls, and while its job is bound: the read answers that
%% the view is unknown, no guest of the old activation runs afterwards,
%% other designs read, and a later version activates and reads.
withdraw_at_three_points(_Config) ->
    [ok = withdraw_at(P) || P <- [waiting, between, bound]].

withdraw_at(Point) ->
    Db = <<"sl_w_", (atom_to_binary(Point))/binary>>,
    D = published_db(Db),
    Self = self(),
    Holders = case Point of
        waiting -> barrel_design_test_util:hold_slots(<<"holder">>, 1);
        between -> ok = barrel_design_test_util:hold(Self, #{reduce => 1}), [];
        bound -> ok = barrel_design_test_util:hold(Self, #{bind => 1}), []
    end,
    Reader = reader(fun() -> grouped(Db, <<"d">>) end),
    Job = case Point of
        waiting -> ok = wait_until(fun() -> in_wait_slot(Reader) end, 5000), none;
        between -> receive {held, reduce, Reader, none} -> none after 10000 -> error(no_hold) end;
        bound -> receive {held, bind, Reader, J} -> J after 10000 -> error(no_hold) end
    end,
    JMon = Job =/= none andalso erlang:monitor(process, Job),
    ok = barrel_design:uninstall(Db, <<"d">>, #{withdraw => true}),
    ?assertEqual([], no_jobs(Db)),
    _ = Job =/= none andalso begin
        ?assertNot(is_process_alive(Job)),
        receive {'DOWN', JMon, process, Job, Why} -> ?assertEqual({shutdown, revoked}, Why) end
    end,
    Trace = instantiations(D),
    _ = case Point of
        waiting -> barrel_design_test_util:release_slots(Holders);
        _ -> Reader ! go
    end,
    ?assertEqual({error, {unknown_view, <<"d">>, <<"v">>}}, answer(Reader)),
    ?assertEqual([], barrel_design_test_util:trace_events(Trace)),
    ok = barrel_design_test_util:unhold(),
    ok = wait_until(fun() -> maps:get(node, barrel_design_slots:info()) =:= 0 end, 5000),
    ok = wait_until(fun() ->
        not maps:is_key(D, maps:get(resident, barrel_design_modules:info()))
    end, 5000),
    {ok, [_, _], _} = grouped(Db, <<"o">>),
    {V2, M2, _} = r_design(<<"d">>, 2, reducers(), <<"max">>),
    {ok, _} = barrel_design:install(Db, V2, M2, #{publish => true}),
    ok = wait_caught_up(Db, {<<"d">>, <<"v">>}),
    {ok, [#{key := <<"Ada">>, value := 10}, #{key := <<"Bea">>, value := 9}], _} =
        grouped(Db, <<"d">>),
    ok.

%% The bound point again: a resumed read answers stale_cursor, a local
%% uninstall gives the same guarantee, and a job killed for another
%% reason stays a reducer failure.
bound_job_variants(_Config) ->
    Self = self(),
    Db = <<"sl_variants">>,
    _ = published_db(Db),
    {ok, [_], #{continuation := C}} = grouped(Db, <<"d">>, #{limit => 1}),
    ok = barrel_design_test_util:hold(Self, #{bind => 1}),
    R1 = reader(fun() -> grouped(Db, <<"d">>, #{continuation => C}) end),
    J1 = receive {held, bind, R1, Ja} -> Ja after 10000 -> error(no_hold) end,
    ok = barrel_design:uninstall(Db, <<"d">>, #{withdraw => true}),
    ?assertNot(is_process_alive(J1)),
    R1 ! go,
    ?assertEqual({error, stale_cursor}, answer(R1)),
    ok = barrel_design_test_util:unhold(),
    %% a local design, uninstalled
    {Local, LM, _} = r_design(<<"l">>, 1, reducers(), <<"reduce">>),
    {ok, _} = barrel_design:install(Db, Local, LM),
    ok = wait_caught_up(Db, {<<"l">>, <<"v">>}),
    ok = barrel_design_test_util:hold(Self, #{bind => 1}),
    R2 = reader(fun() -> grouped(Db, <<"l">>) end),
    J2 = receive {held, bind, R2, Jb} -> Jb after 10000 -> error(no_hold) end,
    M2 = erlang:monitor(process, J2),
    ok = barrel_design:uninstall(Db, <<"l">>),
    receive {'DOWN', M2, process, J2, W2} -> ?assertEqual({shutdown, revoked}, W2)
    after 0 -> error(job_alive_after_uninstall)
    end,
    R2 ! go,
    ?assertEqual({error, {unknown_view, <<"l">>, <<"v">>}}, answer(R2)),
    ok = barrel_design_test_util:unhold(),
    %% a job that dies for its own reason
    {ok, _} = barrel_design:install(Db, Local, LM),
    ok = wait_caught_up(Db, {<<"l">>, <<"v">>}),
    ok = barrel_design_test_util:hold(Self, #{bind => 1}),
    R3 = reader(fun() -> grouped(Db, <<"l">>) end),
    J3 = receive {held, bind, R3, Jc} -> Jc after 10000 -> error(no_hold) end,
    exit(J3, crash),
    R3 ! go,
    ?assertMatch({error, {reduce_failed, _, {worker_died, crash}}}, answer(R3)).

%% The database process dies after committing a policy decision and
%% before ending the activation, with a reducer job of the design bound,
%% and a call to replace it is queued ahead of its exit. The job is gone
%% before the replacement reports the design refused, the old tag is
%% refused, and another design's new activation works.
owner_dies_with_reducer_running(Config) ->
    Db = <<"sl_owner">>,
    D = published_db(Db),
    {Other, OM, _} = r_design(<<"x">>, 1, reducers(), <<"reduce">>),
    {ok, _} = barrel_design:install(Db, Other, OM),
    ok = wait_caught_up(Db, {<<"x">>, <<"v">>}),
    {ok, #{pid := W, activations := #{<<"d">> := OldA}}} = barrel_design_dbs:lookup(Db),
    Self = self(),
    ok = barrel_design_test_util:hold(Self, #{bind => 1}),
    Reader = reader(fun() -> grouped(Db, <<"d">>) end),
    Job = receive {held, bind, Reader, J} -> J after 10000 -> error(no_hold) end,
    WMon = erlang:monitor(process, W),
    ok = sys:suspend(barrel_design_dbs),
    _ = spawn(fun() -> Self ! {ensured, barrel_design_dbs:ensure(Db, restore)} end),
    ok = wait_until(fun() -> queued(barrel_design_dbs, ensure) end, 5000),
    Once = atomics:new(1, []),
    ok = meck:new(barrel_design_catalog, [passthrough, no_link]),
    ok = meck:expect(barrel_design_catalog, put_record, fun(A, B, C) ->
        ok = meck:passthrough([A, B, C]),
        case atomics:compare_exchange(Once, 1, 0, 1) of
            %% dies at once, without terminate: nothing after the commit
            %% point runs
            ok -> exit(self(), kill);
            _ -> ok
        end
    end),
    ok = application:unset_env(barrel_design, publisher),
    _ = spawn(fun() -> try barrel_design_db:reconcile(W) catch exit:_ -> ok end end),
    receive {'DOWN', WMon, process, W, _} -> ok after 10000 -> error(owner_alive) end,
    Trace = instantiations(D),
    ok = sys:resume(barrel_design_dbs),
    {ok, _} = receive {ensured, E} -> E after 10000 -> error(no_ensure) end,
    meck:unload(barrel_design_catalog),
    %% the replacement exists only once its adopt returned: the job is gone
    ?assertNot(is_process_alive(Job)),
    %% the reader holds the dead process's store until it answers
    Reader ! go,
    ?assertMatch({error, {unknown_view, _, _}}, answer(Reader)),
    ok = rebound(Db, W),
    {ok, Report} = barrel_design:published(Db),
    ?assertMatch(#{<<"d">> := #{state := refused_by_policy}}, Report),
    ?assertEqual({error, revoked}, barrel_design_slots:acquire(Db, infinity, {<<"d">>, OldA})),
    %% x runs the same module: the trace stops before it reads
    ?assertEqual([], barrel_design_test_util:trace_events(Trace)),
    {ok, _} = barrel_docdb:put_doc(Db, #{<<"id">> => <<"new">>, <<"type">> => <<"sale">>,
                                         <<"customer">> => <<"Ada">>, <<"cents">> => 100}),
    ok = wait_caught_up(Db, {<<"x">>, <<"v">>}),
    {ok, [#{key := <<"Ada">>, value := 130}, _], _} = grouped(Db, <<"x">>),
    ok = application:set_env(barrel_design, publisher, ?config(publisher, Config)).

%% A database process other than Old serves the database again (its store
%% opens once the dead one's handle is released).
rebound(Db, Old) ->
    wait_until(fun() ->
        case barrel_design_dbs:lookup(Db) of
            {ok, #{pid := P, store := St}} -> P =/= Old andalso St =/= undefined;
            _ -> false
        end
    end, 15000).

queued(Name, Tag) ->
    {messages, Msgs} = process_info(whereis(Name), messages),
    lists:any(fun({'$gen_call', _, Msg}) when is_tuple(Msg) -> element(1, Msg) =:= Tag;
                 (_) -> false
              end, Msgs).

%% The database process dies while its deactivate waits for a bound
%% job. The replacement's adopt waits for that drain, so the job is gone
%% before the replacement serves anything and reports the withdrawal.
owner_dies_during_drain(_Config) ->
    Db = <<"sl_drain">>,
    D = published_db(Db),
    {ok, #{pid := W}} = barrel_design_dbs:lookup(Db),
    Self = self(),
    ok = barrel_design_test_util:hold(Self, #{bind => 1}),
    Reader = reader(fun() -> grouped(Db, <<"d">>) end),
    Job = receive {held, bind, Reader, J} -> J after 10000 -> error(no_hold) end,
    Trace = barrel_design_test_util:trace_calls({barrel_design_slots, adopt, 1},
                                                [{'_', [], [{return_trace}]}], []),
    _ = trace:process(element(1, Trace), Job, true, [procs, monotonic_timestamp]),
    Manager = whereis(barrel_design_slots),
    ok = sys:suspend(Manager),
    _ = spawn(fun() ->
        try barrel_design:uninstall(Db, <<"d">>, #{withdraw => true}) catch exit:_ -> ok end
    end),
    ok = wait_until(fun() -> queued(barrel_design_slots, deactivate) end, 10000),
    exit(W, kill),
    _ = spawn(fun() -> Self ! {ensured, barrel_design_dbs:ensure(Db, restore)} end),
    ok = wait_until(fun() -> queued(barrel_design_slots, adopt) end, 10000),
    ok = sys:resume(Manager),
    {ok, _} = receive {ensured, E} -> E after 10000 -> error(no_ensure) end,
    ?assertNot(is_process_alive(Job)),
    Inst = instantiations(D),
    Reader ! go,
    ?assertMatch({error, {unknown_view, _, _}}, answer(Reader)),
    ok = rebound(Db, W),
    {ok, Report} = barrel_design:published(Db),
    Reported = erlang:monotonic_time(nanosecond),
    ?assertMatch(#{<<"d">> := #{state := withdrawn}}, Report),
    Events = barrel_design_test_util:trace_events(Trace),
    [Exit] = [T || {trace_ts, P, exit, Why, T} <- Events, P =:= Job, Why =:= {shutdown, revoked}],
    [Adopted | _] = [T || {trace_ts, _, return_from, {barrel_design_slots, adopt, 1}, ok, T}
                          <- Events],
    ?assert(Exit < Adopted),
    ?assert(Adopted < Reported),
    ?assertEqual([], barrel_design_test_util:trace_events(Inst)).

%% A database close ends its activations before the view store closes:
%% the source closes, the design process sees it, the bound job exits,
%% then the store closes. Readers answer that the view is unknown, and
%% the process keeps no monitors across close and reopen cycles.
close_drains_activations(_Config) ->
    Db = <<"sl_close">>,
    _ = published_db(Db),
    {ok, #{pid := W, activations := #{<<"d">> := OldA}}} = barrel_design_dbs:lookup(Db),
    {ok, [_], #{continuation := C}} = grouped(Db, <<"d">>, #{limit => 1}),
    Self = self(),
    ok = barrel_design_test_util:hold(Self, #{bind => 1}),
    R1 = reader(fun() -> grouped(Db, <<"d">>) end),
    Job = receive {held, bind, R1, J} -> J after 10000 -> error(no_hold) end,
    R2 = reader(fun() -> grouped(Db, <<"d">>) end),
    ok = wait_until(fun() -> in_wait_slot(R2) end, 5000),
    {ok, Source} = barrel_docdb:db_pid(Db),
    Trace = barrel_design_test_util:trace_calls({barrel_design_store, close, 1}, true, []),
    [_ = trace:process(element(1, Trace), P, true, [procs, monotonic_timestamp]) || P <- [Source, Job]],
    _ = trace:process(element(1, Trace), W, true, ['receive', monotonic_timestamp]),
    Asked = erlang:monotonic_time(nanosecond),
    ok = barrel_docdb:close_db(Db),
    ok = wait_until(fun() -> not is_process_alive(Job) end, 10000),
    R1 ! go,
    ?assertEqual({error, {unknown_view, <<"d">>, <<"v">>}}, answer(R1)),
    ?assertEqual({error, {unknown_view, <<"d">>, <<"v">>}}, answer(R2)),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =:= {error, not_found} end, 10000),
    Events = barrel_design_test_util:trace_events(Trace),
    [_Closed] = [T || {trace_ts, P, exit, _, T} <- Events, P =:= Source],
    %% the process learns of the close from the database's 'DOWN', or
    %% first from a view whose feed read met the closing store
    [Seen | _] = [T || {trace_ts, P, 'receive', Msg, T} <- Events, P =:= W, learns(Msg, Source)],
    [Gone] = [T || {trace_ts, P, exit, {shutdown, revoked}, T} <- Events, P =:= Job],
    [StoreClosed | _] = [T || {trace_ts, P, call, {barrel_design_store, close, _}, T} <- Events,
                              P =:= W],
    ?assert(Asked < Seen andalso Seen < Gone andalso Gone < StoreClosed),
    ?assertEqual({error, revoked}, barrel_design_slots:acquire(Db, infinity, {<<"d">>, OldA})),
    ok = barrel_design_test_util:unhold(),
    %% the same instance reopened: the cursor is gone with the close
    {ok, _} = barrel_docdb:create_db(Db),
    ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =/= {error, not_found} end, 10000),
    ok = wait_caught_up(Db, {<<"d">>, <<"v">>}),
    ?assertEqual({error, stale_cursor}, grouped(Db, <<"d">>, #{continuation => C})),
    {monitors, Base} = quiet_monitors(W),
    [begin
         ok = barrel_docdb:close_db(Db),
         ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =:= {error, not_found} end, 10000),
         {ok, _} = barrel_docdb:create_db(Db),
         ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =/= {error, not_found} end, 10000)
     end || _ <- lists:seq(1, 20)],
    {monitors, After} = quiet_monitors(W),
    ?assertEqual(length(Base), length(After)),
    %% deleted and recreated: a new instance
    {ok, [_], #{continuation := C2}} = grouped(Db, <<"d">>, #{limit => 1}),
    {ok, #{activations := #{<<"d">> := A2}}} = barrel_design_dbs:lookup(Db),
    ok = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    ok = sales(Db, 4),
    {Design, Mods, _} = r_design(<<"d">>, 3, reducers(), <<"reduce">>),
    {ok, _} = barrel_design:install(Db, Design, Mods),
    ok = wait_caught_up(Db, {<<"d">>, <<"v">>}),
    ?assertEqual({error, revoked}, barrel_design_slots:acquire(Db, infinity, {<<"d">>, A2})),
    {ok, [#{key := <<"Ada">>, value := 6}, #{key := <<"Bea">>, value := 4}], _} =
        grouped(Db, <<"d">>),
    ?assertEqual({error, invalid_continuation}, grouped(Db, <<"d">>, #{continuation => C2})).

%% A process's monitors between two messages. A call it is making holds a
%% monitor on the callee until the reply, so read them while it is
%% suspended in its receive loop.
quiet_monitors(Pid) ->
    ok = sys:suspend(Pid),
    try process_info(Pid, monitors) after ok = sys:resume(Pid) end.

learns({'DOWN', _, process, Source, _}, Source) -> true;
learns({'EXIT', _, {shutdown, {db_unavailable, _}}}, _Source) -> true;
learns(_, _) -> false.

%% The slot manager is killed while a reducer occupies the only slot. Its
%% job dies before the new manager serves anything, the reader survives
%% with an exact answer, and work resumes under fresh activations.
slot_manager_restart(_Config) ->
    Db = <<"sl_restart">>,
    _ = published_db(Db),
    Self = self(),
    ok = barrel_design_test_util:hold(Self, #{bind => 1}),
    Reader = reader(fun() -> grouped(Db, <<"d">>) end),
    Job = receive {held, bind, Reader, J} -> J after 10000 -> error(no_hold) end,
    {ok, #{pid := W}} = barrel_design_dbs:lookup(Db),
    Old = whereis(barrel_design_slots),
    Trace = barrel_design_test_util:trace_calls({barrel_design_slots, bind, 2}, true, []),
    [_ = trace:process(element(1, Trace), P, true, [procs, monotonic_timestamp]) || P <- [Job, Old]],
    exit(Old, kill),
    ok = wait_until(fun() ->
        P = whereis(barrel_design_slots), is_pid(P) andalso P =/= Old
    end, 10000),
    New = whereis(barrel_design_slots),
    %% a call is served only once its init has made sure old jobs are gone
    _ = barrel_design_slots:info(),
    ?assertNot(is_process_alive(Job)),
    ?assertEqual([], ets:tab2list(barrel_design_slots:jobs_table())),
    Reader ! go,
    ?assertEqual({error, {unknown_view, <<"d">>, <<"v">>}}, answer(Reader)),
    ok = barrel_design_test_util:unhold(),
    ok = wait_until(fun() ->
        case barrel_design_dbs:lookup(Db) of
            {ok, #{pid := P}} -> P =/= W;
            _ -> false
        end
    end, 10000),
    ok = wait_caught_up(Db, {<<"d">>, <<"v">>}),
    {ok, [_, _], _} = grouped(Db, <<"d">>),
    Events = barrel_design_test_util:trace_events(Trace),
    [JobExit] = [T || {trace_ts, P, exit, _, T} <- Events, P =:= Job],
    Binds = [T || {trace_ts, _, call, {barrel_design_slots, bind, [{_, M}, _]}, T} <- Events,
                  M =:= New],
    ?assertNotEqual([], Binds),
    ?assert(lists:all(fun(T) -> T > JobExit end, Binds)),
    ?assertNot(is_process_alive(W)),
    ?assertEqual(0, ets:select_count(barrel_design_cursors,
                                     [{{'_', '_', '_', '_', '_', '_', '_', '_', '_', W}, [],
                                       [true]}])).

%% Killed between a job's spawn and its bind: the runner kills its own
%% job, which never runs guest code.
manager_killed_before_bind(_Config) ->
    Db = <<"sl_prebind">>,
    D = published_db(Db),
    Self = self(),
    ok = meck:new(barrel_design_guest, [passthrough, no_link]),
    Once = atomics:new(1, []),
    ok = meck:expect(barrel_design_guest, bind_job, fun(Slot, Job) ->
        case atomics:compare_exchange(Once, 1, 0, 1) of
            ok -> Self ! {before_bind, self(), Job}, receive go -> ok end;
            _ -> ok
        end,
        meck:passthrough([Slot, Job])
    end),
    Reader = reader(fun() -> grouped(Db, <<"d">>) end),
    Job = receive {before_bind, Reader, J} -> J after 10000 -> error(no_hold) end,
    Trace = instantiations(D),
    Manager = whereis(barrel_design_slots),
    ok = sys:suspend(Manager),
    Reader ! go,
    ok = wait_until(fun() -> queued(barrel_design_slots, bind) end, 5000),
    exit(Manager, kill),
    ?assertEqual({error, {unknown_view, <<"d">>, <<"v">>}}, answer(Reader)),
    ?assertNot(is_process_alive(Job)),
    meck:unload(barrel_design_guest),
    Events = barrel_design_test_util:trace_events(Trace),
    ?assertEqual([], [E || E <- Events, element(2, E) =:= Job]).

%% A reader between reducer calls while no manager is registered: its
%% next call is refused, its release returns, and it survives.
release_without_manager(_Config) ->
    Db = <<"sl_nomanager">>,
    _ = published_db(Db),
    Self = self(),
    ok = barrel_design_test_util:hold(Self, #{reduce => 1}),
    Reader = reader(fun() -> grouped(Db, <<"d">>) end),
    receive {held, reduce, Reader, none} -> ok after 10000 -> error(no_hold) end,
    ok = sys:suspend(barrel_design_sup),
    try
        exit(whereis(barrel_design_slots), kill),
        ok = wait_until(fun() -> whereis(barrel_design_slots) =:= undefined end, 5000),
        Reader ! go,
        ?assertEqual({error, {unknown_view, <<"d">>, <<"v">>}}, answer(Reader))
    after
        ok = sys:resume(barrel_design_sup)
    end,
    ok = wait_until(fun() -> is_pid(whereis(barrel_design_slots)) end, 10000).

%% One manager over many reducer batches, indexing batches and a
%% cancelled caller: the jobs table holds only live, bound jobs.
jobs_table_settles(_Config) ->
    Db = <<"sl_jobs">>,
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    ok = sales(Db, 60),
    {Design, Mods, _} = r_design(<<"t">>, 1, reducers(), <<"reduce">>),
    {ok, _} = barrel_design:install(Db, Design, Mods),
    Wasm = guest("open_by_customer.wasm"),
    WD = crypto:hash(sha256, Wasm),
    [{ok, _} | _] = barrel_docdb:put_docs(Db, [inv(I) || I <- lists:seq(1001, 1200)]),
    {ok, _} = barrel_design:install(Db, (wasm_design(WD))#{name => <<"ar">>}, #{WD => Wasm}),
    ok = wait_caught_up(Db, {<<"t">>, <<"v">>}),
    ok = wait_caught_up(Db, ?V),
    [{ok, [_, _], _} = grouped(Db, <<"t">>) || _ <- lists:seq(1, 5)],
    ok = barrel_design_test_util:hold(self(), #{bind => 1}),
    Cancelled = spawn(fun() -> grouped(Db, <<"t">>) end),
    receive {held, bind, Cancelled, _} -> ok after 10000 -> error(no_hold) end,
    1 = maps:get(running, barrel_design_slots:info()),
    exit(Cancelled, kill),
    ok = wait_until(fun() -> maps:get(running, barrel_design_slots:info()) =:= 0 end, 10000),
    ?assertEqual([], [J || {J, _, _} <- ets:tab2list(barrel_design_slots:jobs_table()),
                           not is_process_alive(J)]),
    ?assertEqual(0, ets:info(barrel_design_slots:jobs_table(), size)).

%% A controlled job bound under the design's real activation: a close
%% keeps the view store open while the suspended manager cannot drain,
%% past any timeout, and closes it after the job is gone; killing the
%% manager instead closes it once the job died through its link.
store_waits_for_drain(_Config) ->
    [ok = store_waits(Then) || Then <- [resume, kill]].

store_waits(Then) ->
    Db = <<"sl_store_", (atom_to_binary(Then))/binary>>,
    _ = published_db(Db),
    {ok, #{pid := W, store := Store, activations := #{<<"d">> := A}}} =
        barrel_design_dbs:lookup(Db),
    Self = self(),
    Holder = spawn(fun() ->
        {ok, Slot} = barrel_design_slots:acquire(Db, infinity, {<<"d">>, A}),
        Job = spawn(fun() -> receive never -> ok end end),
        ok = barrel_design_slots:bind(Slot, Job),
        Self ! {bound, Job},
        receive stop -> ok end
    end),
    Job = receive {bound, J} -> J after 5000 -> error(not_bound) end,
    Trace = barrel_design_test_util:trace_calls({barrel_design_store, close, 1}, true, []),
    _ = trace:process(element(1, Trace), Job, true, [procs, monotonic_timestamp]),
    Manager = whereis(barrel_design_slots),
    ok = sys:suspend(Manager),
    _ = spawn(fun() -> barrel_docdb:close_db(Db) end),
    receive after 6000 -> ok end,
    ?assert(is_process_alive(Job)),
    ?assert(store_open(Store)),
    _ = case Then of
        resume -> ok = sys:resume(Manager);
        kill -> exit(Manager, kill)
    end,
    ok = wait_until(fun() -> not is_process_alive(Job) end, 10000),
    ok = wait_until(fun() -> not store_open(Store) end, 10000),
    Events = barrel_design_test_util:trace_events(Trace),
    [Gone] = [{Why, T} || {trace_ts, P, exit, Why, T} <- Events, P =:= Job],
    Closes = [T || {trace_ts, P, call, {barrel_design_store, close, _}, T} <- Events, P =:= W],
    ?assertMatch([_ | _], Closes),
    {Why, GoneAt} = Gone,
    _ = Then =:= resume andalso ?assertEqual({shutdown, revoked}, Why),
    ?assert(lists:all(fun(T) -> T > GoneAt end, Closes)),
    Holder ! stop,
    ok = wait_until(fun() -> is_pid(whereis(barrel_design_slots)) end, 10000),
    ok.

store_open(Store) ->
    try barrel_design_store:snapshot(Store) of
        {ok, Snap} -> barrel_design_store:release(Snap), true;
        _ -> false
    catch
        _:_ -> false
    end.
