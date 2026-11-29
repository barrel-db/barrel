%% The node-wide guest budget: with node_jobs => 1, indexing in two
%% databases and a preview never run two guest jobs at once, a preview's
%% wait for a slot counts against its deadline, and a cancelled caller
%% frees its slot only once its guest job is gone.
-module(barrel_design_slots_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([one_job_node_wide/1, four_callers/1, preview_wait_counts/1,
         cancellation_waits_for_job/1, default_is_half_the_schedulers/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [guest/1, invoice/5, wait_caught_up/2, wait_until/2]).

-define(V, {<<"ar">>, <<"open">>}).
-define(SELECT, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>).
-define(FIELDS, [{[<<"customer">>], text}, {[<<"due_on">>], text},
                 {[<<"line_cents">>], {array, i64}}]).

all() ->
    [one_job_node_wide, four_callers, preview_wait_counts, cancellation_waits_for_job,
     default_is_half_the_schedulers].

init_per_suite(Config) ->
    ok = barrel_design_test_util:start(Config, #{node_jobs => 1}),
    Config.

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(_Case, Config) ->
    ok = barrel_design_slots:reset_peaks(),
    Config.

end_per_testcase(_Case, _Config) ->
    [begin _ = barrel_design:uninstall(Db, <<"ar">>), barrel_docdb:delete_db(Db) end
     || Db <- barrel_docdb:list_dbs(), Db =/= <<"_barrel_system">>],
    ok.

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
    {ok, Slot} = barrel_design_slots:acquire(<<"holder">>),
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
        ok = application:set_env(barrel_design, node_jobs, 1)
    end.
