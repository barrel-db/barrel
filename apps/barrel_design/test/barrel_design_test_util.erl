%% Shared fixtures for the barrel_design suites.
-module(barrel_design_test_util).

-export([start/1, start/2, stop/0, guest/1, invoice/5, all_rows/2, all_rows/3,
         recompute/2, recompute/3, normalized_view/2, wait_until/2, wait_caught_up/2,
         guest_calls/0, design/3, hold/2, unhold/0, hold_slots/2, release_slots/1,
         self_publisher/0, trace_calls/3, trace_events/1, spawn_reader/4, waiting_for_slot/1,
         start_collector/0, collected/1]).

-include_lib("common_test/include/ct.hrl").

start(Config) -> start(Config, #{}).

start(Config, DesignEnv) ->
    Priv = ?config(priv_dir, Config),
    _ = application:load(barrel_docdb),
    ok = application:set_env(barrel_docdb, data_dir, filename:join(Priv, "docdb")),
    _ = application:load(barrel_design),
    ok = application:set_env(barrel_design, data_dir, filename:join(Priv, "design")),
    maps:foreach(fun(K, V) -> ok = application:set_env(barrel_design, K, V) end, DesignEnv),
    {ok, _} = application:ensure_all_started(barrel_design),
    ok.

%% A suite's settings end with it: the suites share one VM.
stop() ->
    _ = application:stop(barrel_design),
    _ = application:stop(barrel_docdb),
    _ = application:unload(barrel_design),
    ok.

guest(Name) ->
    Here = filename:dirname(code:which(?MODULE)),
    Dirs = [filename:join(Here, "guests"),
            filename:join([Here, "..", "..", "..", "..", "apps", "barrel_design", "test", "guests"])],
    [Path | _] = [P || D <- Dirs, P <- [filename:join(D, Name)], filelib:is_file(P)],
    {ok, Bin} = file:read_file(Path),
    Bin.

invoice(Id, Customer, Status, Due, Lines) ->
    #{<<"id">> => Id, <<"type">> => <<"invoice">>, <<"customer">> => Customer,
      <<"status">> => Status, <<"due_on">> => Due, <<"line_cents">> => Lines}.

design(Name, Version, Views) ->
    #{name => Name, version => Version, views => Views}.

%% Every row of the view's current generation, paging with continuations.
all_rows(Db, View) -> all_rows(Db, View, #{}).

all_rows(Db, View, Opts) ->
    page(Db, View, Opts#{reduce => false, limit => 7}, []).

page(Db, View, Opts, Acc) ->
    case barrel_design:query(Db, View, Opts) of
        {ok, Rows, #{continuation := C}} -> page(Db, View, Opts#{continuation => C}, Acc ++ Rows);
        {ok, Rows, _} -> {ok, Acc ++ Rows};
        {error, _} = Error -> Error
    end.

%% The rows a clean build of a normalized view gives over the database's
%% live documents, in index order.
recompute(Db, View) -> recompute(Db, View, undefined).

recompute(Db, #{select := Select} = View, Module) ->
    {ok, Sel} = barrel_design_manifest:selector(Select),
    {ok, Docs} = barrel_docdb:fold_docs(Db, fun(Doc, Acc) -> {ok, [Doc | Acc]} end, []),
    Selected = [maps:remove(<<"_rev">>, D) || D <- lists:reverse(Docs),
                                               barrel_design_manifest:selected(Sel, D)],
    Results = case View of
        #{map := native} -> [barrel_design_native:map(View, D) || D <- Selected];
        #{map := #{export := E, fields := F}} ->
            Spec = #{export => E, fields => F, key => maps:get(key, View),
                     value => maps:get(value, View), limits => maps:get(limits, View)},
            barrel_design_slots:with(<<"recompute">>, infinity, fun(Slot) ->
                barrel_design_guest:run(Module, Spec, Selected, #{slot => Slot})
            end)
    end,
    Rows = lists:append([[{barrel_design_key:encode(K), barrel_design_key:encode(Id), Ord,
                           #{id => Id, key => K, value => V}}
                          || {Ord, {K, V}} <- lists:enumerate(0, R)]
                         || {#{<<"id">> := Id}, {ok, R}} <- lists:zip(Selected, Results)]),
    [Row || {_, _, _, Row} <- lists:sort(Rows)].

normalized_view(Design, Name) ->
    {ok, #{views := #{Name := V}}} = barrel_design_manifest:normalize(Design),
    V.

wait_until(Fun, Ms) when Ms =< 0 ->
    case Fun() of true -> ok; false -> {error, timeout} end;
wait_until(Fun, Ms) ->
    case Fun() of
        true -> ok;
        false -> receive after 10 -> wait_until(Fun, Ms - 10) end
    end.

%% Wait, by observing status only (no refresh, no freshness read), until
%% the view's current generation covers the database's last write.
wait_caught_up(Db, View) ->
    {ok, #{last_seq := Target}} = barrel_docdb:db_observed_version(Db),
    ok = wait_until(fun() ->
        case barrel_design:status(Db, View) of
            {ok, #{status := complete, checkpoint := #{last_seq := Cp}} = S} ->
                Cp >= Target andalso not maps:is_key(rebuilding, S);
            _ -> false
        end
    end, 20000).

guest_calls() ->
    maps:get(guest_calls, barrel_design_stats:get()).

%% Hold guest runners at a point, telling Parent `{held, Point, Runner,
%% Job}': `bind' after a job is bound and before it starts, `reduce'
%% after a reducer call returned. At most N runners stop at each point;
%% a held runner goes on when it receives `go'.
hold(Parent, Points) ->
    Bind = counter(maps:get(bind, Points, 0)),
    Reduce = counter(maps:get(reduce, Points, 0)),
    ok = meck:new(barrel_design_guest, [passthrough, no_link]),
    ok = meck:expect(barrel_design_guest, bind_job, fun(Slot, Job) ->
        R = meck:passthrough([Slot, Job]),
        _ = R =:= ok andalso take(Bind) andalso wait_go(Parent, bind, Job),
        R
    end),
    ok = meck:expect(barrel_design_guest, reduce, fun(M, Spec, Batch, Re, Opts) ->
        R = meck:passthrough([M, Spec, Batch, Re, Opts]),
        _ = take(Reduce) andalso wait_go(Parent, reduce, none),
        R
    end).

unhold() ->
    try meck:unload(barrel_design_guest) catch error:{not_mocked, _} -> ok end,
    ok.

counter(N) ->
    C = atomics:new(1, []),
    ok = atomics:put(C, 1, N),
    C.

take(C) ->
    atomics:sub_get(C, 1, 1) >= 0.

wait_go(Parent, Point, Job) ->
    Parent ! {held, Point, self(), Job},
    receive go -> true end.

%% N processes each holding a slot (tag none) until released, each for
%% its own database name so the per-database cap does not stop them.
hold_slots(Prefix, N) ->
    Parent = self(),
    Pids = [spawn(fun() ->
                Db = <<Prefix/binary, "_", (integer_to_binary(I))/binary>>,
                {ok, S} = barrel_design_slots:acquire(Db, infinity),
                Parent ! {holding, self()},
                receive release -> barrel_design_slots:release(S) end
            end) || I <- lists:seq(1, N)],
    [receive {holding, P} -> ok end || P <- Pids],
    Pids.

release_slots(Pids) ->
    [P ! release || P <- Pids],
    ok.

%% A publisher config signing with a fresh key, which the node trusts for
%% the database it publishes from.
self_publisher() ->
    {_Pub, Priv} = crypto:generate_key(eddsa, ed25519),
    #{key_id => <<"self">>, private_key => Priv, may_sign => #{all => all}}.

%% Calls of one function by any process, with monotonic timestamps, until
%% trace_events/1.
trace_calls(MFA, MatchSpec, Flags) ->
    Parent = self(),
    Tracer = spawn(fun() -> collect(Parent, []) end),
    S = trace:session_create(test_calls, Tracer, []),
    _ = trace:function(S, MFA, MatchSpec, [global]),
    _ = trace:process(S, all, true, [call, monotonic_timestamp | Flags]),
    {S, Tracer}.

trace_events({S, Tracer}) ->
    _ = trace:session_destroy(S),
    Tracer ! {done, self()},
    receive {events, E} -> E after 5000 -> error(no_trace_events) end.

collect(Parent, Acc) ->
    receive
        {done, Parent} -> Parent ! {events, lists:reverse(Acc)};
        Event -> collect(Parent, [Event | Acc])
    end.

%% A process that runs M:F(A...) and sends `{read, self(), Result}' to
%% Parent, which may be on another node.
spawn_reader(Parent, M, F, A) ->
    spawn(fun() -> Parent ! {read, self(), apply(M, F, A)} end).

%% Whether Pid is waiting in the slot manager for capacity.
waiting_for_slot(Pid) ->
    case process_info(Pid, current_stacktrace) of
        {current_stacktrace, St} -> lists:keymember(barrel_design_slots, 1, St);
        undefined -> false
    end.

%% A process on a peer that keeps the messages it gets, for a test node
%% the peer cannot send to; collected/1 returns them, oldest first.
start_collector() ->
    spawn(fun() -> collector([]) end).

collector(Acc) ->
    receive
        {get, From} -> From ! {collected, lists:reverse(Acc)}, collector(Acc);
        M -> collector([M | Acc])
    end.

collected(C) ->
    C ! {get, self()},
    receive {collected, L} -> L after 5000 -> [] end.
