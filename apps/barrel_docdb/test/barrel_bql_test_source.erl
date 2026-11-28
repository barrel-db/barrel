%% A fixed-rows FROM source for the registered-source tests:
%% `rows(N[, push => true])' yields #{id, n, key => [g, n]} for 1..N in
%% n order, paged by chunk_size. With push it narrows on `n =' itself
%% (a pushdown); without it returns every row and relies on the
%% executor to apply WHERE. Every call is reported to the test process
%% registered as `bql_test_source_probe', when there is one. Its pages
%% replay exactly, so each carries a `page_start'; `timeout => Ms' sets
%% its default deadline, and `stall => N' makes it stop at the deadline
%% after N rows of a page.
-module(barrel_bql_test_source).
-behaviour(barrel_bql_source).

-export([init_args/2, run/4, ordered/2, explain/2, default_timeout/2, release/2]).

init_args([N], Named) when is_integer(N), N >= 0 ->
    case maps:keys(Named) -- [<<"push">>, <<"timeout">>, <<"stall">>] of
        [] -> {ok, #{n => N, push => maps:get(<<"push">>, Named, false) =:= true,
                     timeout => maps:get(<<"timeout">>, Named, infinity),
                     stall => maps:get(<<"stall">>, Named, none)}};
        Unknown -> {error, {unknown_options, Unknown}}
    end;
init_args(_Positional, _Named) ->
    {error, count_required}.

run(_Db, #{n := N, push := Push} = Args, Query, Opts) ->
    report({Query, Opts}),
    #{where := Where, chunk_size := Chunk} = Query,
    All = [row(I) || I <- lists:seq(1, N)],
    Rows = case Push of
        true -> [R || R <- All, pushed(Where, R)];
        false -> All
    end,
    Start = maps:get(continuation, Query, 0),
    Page0 = lists:sublist(Rows, Start + 1, Chunk),
    Stalled = case maps:get(stall, Args, none) of
        K when is_integer(K), K < length(Page0) ->
            past(maps:get(deadline, Opts, infinity));
        _ -> false
    end,
    Page = case Stalled of
        true -> lists:sublist(Page0, maps:get(stall, Args));
        false -> Page0
    end,
    Next = Start + length(Page),
    Meta0 = case Next < length(Rows) of
        true -> #{continuation => Next, pages => served};
        false -> #{pages => served}
    end,
    Meta1 = case Stalled of true -> Meta0#{timeout => true}; false -> Meta0 end,
    Meta = case maps:get(pin, Opts, false) of
        true -> Meta1#{page_start => Start};
        false -> Meta1
    end,
    {ok, Page, Meta}.

default_timeout(_Db, #{timeout := T}) -> T;
default_timeout(_Db, _) -> infinity.

release(_Args, Start) ->
    case whereis(bql_test_source_probe) of
        undefined -> ok;
        Pid -> Pid ! {source_released, Start}, ok
    end.

past(infinity) -> false;
past(D) -> erlang:monotonic_time(millisecond) >= D.

ordered(_Args, {[<<"n">>], asc}) -> true;
ordered(_Args, _Order) -> false.

explain(#{n := N}, _Query) -> #{rows => N}.

row(I) ->
    #{<<"id">> => integer_to_binary(I), <<"n">> => I, <<"key">> => [<<"g">>, I]}.

pushed(Where, Row) ->
    lists:all(fun({path, [<<"n">>], V}) -> maps:get(<<"n">>, Row) =:= V;
                 (_) -> true
              end, Where).

report(Query) ->
    case whereis(bql_test_source_probe) of
        undefined -> ok;
        Pid -> Pid ! {source_run, Query}
    end.
