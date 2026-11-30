-module(barrel_vectordb_scan_tests).
-include_lib("eunit/include/eunit.hrl").

%% A narrow filter's full scan runs in its own process: the store keeps
%% answering, the scan reads the store as of its search, scans beyond
%% max_scans wait their turn, and a stop or a failure ends them cleanly.
%%
%% Each store holds 32 documents outside the filter at the query point and
%% two eligible ones further away, so the index pass finds no eligible
%% candidate and the search falls back to the scan. The held filter blocks
%% only in the scan process, never in the store.

scan_test_() ->
    [{"store answers during a scan", {timeout, 60, fun serves_during_scan/0}},
     {"scans beyond max_scans wait", {timeout, 60, fun queued_scan/0}},
     {"stop ends a running scan", {timeout, 60, fun stop_during_scan/0}},
     {"failing predicate in the scan", {timeout, 60, fun failing_predicate/0}},
     {"caller gone during a scan", {timeout, 60, fun caller_gone/0}}].

serves_during_scan() ->
    with_store(#{}, 0, fun(Store, _Config) ->
        Searcher = search_async(Store, held_filter(Store)),
        Worker = scanning(),
        ?assertEqual(34, barrel_vectordb:count(Store)),
        ?assertMatch({ok, _}, barrel_vectordb:get(Store, <<"a">>)),
        ?assertMatch({ok, #{scans := #{running := 1, queued := 0}}},
                     barrel_vectordb:stats(Store)),
        %% closer than a and b, written after the held search was handled
        ok = barrel_vectordb:add_vector(Store, <<"c">>, <<"needle">>, #{box => inbox},
                                        [1.0, 0.5]),
        Worker ! go,
        ?assertEqual([<<"a">>, <<"b">>], ids(result(Searcher))),
        ?assertEqual([<<"c">>, <<"a">>, <<"b">>],
                     ids(barrel_vectordb:search_vector(Store, [1.0, 0.0],
                                                       #{k => 3, filter => fun inbox/1})))
    end).

queued_scan() ->
    with_store(#{max_scans => 1}, 0, fun(Store, _Config) ->
        First = search_async(Store, held_filter(Store)),
        FirstWorker = scanning(),
        Second = search_async(Store, held_filter(Store)),
        ok = wait_until(fun() -> scans(Store) =:= #{running => 1, queued => 1} end),
        FirstWorker ! go,
        SecondWorker = scanning(),
        SecondWorker ! go,
        ?assertEqual([<<"a">>, <<"b">>], ids(result(First))),
        ?assertEqual([<<"a">>, <<"b">>], ids(result(Second))),
        ok = wait_until(fun() -> scans(Store) =:= #{running => 0, queued => 0} end)
    end).

stop_during_scan() ->
    with_store(#{}, 0, fun(Store, Config) ->
        Searcher = search_async(Store, held_filter(Store)),
        Worker = scanning(),
        ok = barrel_vectordb:stop(Store),
        ?assertEqual({error, closed}, result(Searcher)),
        ?assertNot(is_process_alive(Worker)),
        %% the database closed cleanly: the same path opens again
        {ok, Reopened} = barrel_vectordb:start_link(Config),
        ?assertEqual(34, barrel_vectordb:count(Reopened)),
        Reopened
    end).

failing_predicate() ->
    with_store(#{}, 0, fun(Store, _Config) ->
        Filter = fun(#{box := Box} = Meta) ->
                     case self() of
                         Store -> Box =:= inbox;
                         _ -> error({bad_predicate, Meta})
                     end
                 end,
        ?assertEqual({error, invalid_filter},
                     barrel_vectordb:search_vector(Store, [1.0, 0.0], #{k => 3, filter => Filter})),
        ?assertEqual(34, barrel_vectordb:count(Store))
    end).

caller_gone() ->
    %% enough documents for several scan batches, so the scan checks its
    %% caller after the held one
    with_store(#{}, 600, fun(Store, _Config) ->
        {Caller, _} = search_async(Store, held_filter(Store)),
        Worker = scanning(),
        Ref = erlang:monitor(process, Worker),
        exit(Caller, kill),
        Worker ! go,
        receive {'DOWN', Ref, process, Worker, Why} -> ?assertEqual(normal, Why) end,
        ok = wait_until(fun() -> scans(Store) =:= #{running => 0, queued => 0} end),
        ?assertEqual(634, barrel_vectordb:count(Store))
    end).

%%====================================================================
%% Helpers
%%====================================================================

with_store(Extra, More, Test) ->
    Name = binary:encode_hex(crypto:strong_rand_bytes(12)),
    Dir = filename:join("/tmp", "scan-" ++ binary_to_list(Name)),
    Config = Extra#{name => Name, path => Dir, dimension => 2,
                    hnsw => #{distance_fn => euclidean}},
    {ok, Store} = barrel_vectordb:start_link(Config),
    Outside = [{integer_to_binary(I), <<"needle">>, #{box => sent}, [1.0, 0.0]}
               || I <- lists:seq(1, 32 + More)],
    Inside = [{<<"a">>, <<"needle">>, #{box => inbox}, [1.0, 2.0]},
              {<<"b">>, <<"needle">>, #{box => inbox}, [1.0, 3.0]}],
    {ok, _} = barrel_vectordb:add_vector_batch(Store, Outside ++ Inside),
    try
        case Test(Store, Config) of
            Reopened when is_pid(Reopened) -> stop_quietly(Reopened);
            _ -> ok
        end
    after
        stop_quietly(Store),
        file:del_dir_r(Dir)
    end.

stop_quietly(Store) ->
    try barrel_vectordb:stop(Store) catch _:_ -> ok end.

inbox(#{box := Box}) -> Box =:= inbox.

%% Passes the inbox documents. In a scan process it first reports itself to
%% the test and waits for `go', once per process.
held_filter(Store) ->
    Test = self(),
    fun(Meta) ->
        case self() =:= Store orelse get(held) =:= true of
            true -> ok;
            false ->
                put(held, true),
                Test ! {scanning, self()},
                receive go -> ok end
        end,
        inbox(Meta)
    end.

scanning() ->
    receive {scanning, Worker} -> Worker after 10000 -> error(no_scan) end.

search_async(Store, Filter) ->
    Test = self(),
    Ref = make_ref(),
    Pid = spawn(fun() ->
        Test ! {Ref, barrel_vectordb:search_vector(Store, [1.0, 0.0],
                                                   #{k => 3, filter => Filter})}
    end),
    {Pid, Ref}.

result({_, Ref}) ->
    receive {Ref, Result} -> Result after 30000 -> error(no_result) end.

ids({ok, Hits}) -> [Id || #{key := Id} <- Hits].

scans(Store) ->
    {ok, #{scans := Scans}} = barrel_vectordb:stats(Store),
    Scans.

wait_until(Fun) -> wait_until(Fun, 500).

wait_until(_Fun, 0) -> error(timeout);
wait_until(Fun, N) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(10), wait_until(Fun, N - 1)
    end.
