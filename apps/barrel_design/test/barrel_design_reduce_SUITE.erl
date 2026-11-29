%% Wasm reducers at read time: one binary in both roles with role-gated
%% imports, bounded group state, one deadline per request, resumption at
%% the first undelivered row, preview of every design shape, input caps
%% and module lifetimes.
-module(barrel_design_reduce_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([one_binary_both_roles/1, wrong_role_imports_trap/1, max_reducer/1,
         byte_rule_at_install/1, large_group_bounded/1, scan_stop_carries_partial/1,
         deadline_inside_groups/1, no_progress_no_continuation/1, empty_range/1,
         native_values_bounded/1, oversized_output_fails/1, one_deadline_per_fold/1,
         fresh_budget_on_resume/1, stop_resumes_after_row/1, stop_before_resumes_at_row/1,
         streaming_timeout_resumes/1, materializing_timeout_no_token/1,
         preview_shapes/1, preview_catches_partition_dependence/1, preview_limits/1,
         input_caps_before_encoding/1, reducer_upgrade_keeps_cursor/1,
         gc_keeps_cursor_modules/1, sum_reads_run_no_guest/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [wait_caught_up/2, wait_until/2, guest_calls/0]).

-define(SELECT, <<"SELECT * FROM db WHERE type = 'sale'">>).
-define(V, {<<"rd">>, <<"by_customer">>}).
-define(CUSTOMERS, [<<"Ada">>, <<"Bea">>, <<"Cy">>, <<"Dee">>]).

all() ->
    [one_binary_both_roles, wrong_role_imports_trap, max_reducer, byte_rule_at_install,
     large_group_bounded, scan_stop_carries_partial, deadline_inside_groups,
     no_progress_no_continuation, empty_range, native_values_bounded, oversized_output_fails,
     one_deadline_per_fold, fresh_budget_on_resume, stop_resumes_after_row,
     stop_before_resumes_at_row, streaming_timeout_resumes, materializing_timeout_no_token,
     preview_shapes, preview_catches_partition_dependence, preview_limits,
     input_caps_before_encoding, reducer_upgrade_keeps_cursor, gc_keeps_cursor_modules,
     sum_reads_run_no_guest].

init_per_suite(Config) ->
    ok = barrel_design_test_util:start(Config),
    Wat = barrel_design_test_util:guest("reducers.wat"),
    {ok, D, _} = barrel_design:module({wat, Wat}),
    [{wat, Wat}, {digest, D} | Config].

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(Case, Config) ->
    Db = <<"rd_", (atom_to_binary(Case))/binary>>,
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    [{db, Db} | Config].

end_per_testcase(_Case, Config) ->
    _ = meck:unload(),
    Db = ?config(db, Config),
    case barrel_design:list(Db) of
        {ok, Designs} -> [barrel_design:uninstall(Db, N) || N <- maps:keys(Designs)];
        _ -> ok
    end,
    _ = barrel_docdb:delete_db(Db),
    ok.

%%====================================================================
%% Designs and data
%%====================================================================

modules(Config) -> #{?config(digest, Config) => {wat, ?config(wat, Config)}}.

wasm_view(Config, Reduce) ->
    #{select => ?SELECT,
      map => #{module => ?config(digest, Config),
               fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
      key => #{type => text}, value => #{type => i64}, reduce => Reduce}.

native_view(Config, Export) ->
    #{select => ?SELECT,
      key => #{path => [<<"customer">>], type => text},
      value => #{path => [<<"cents">>], type => i64},
      reduce => #{module => ?config(digest, Config), export => Export, value => #{type => i64}}}.

sum_view() ->
    #{select => ?SELECT,
      key => #{path => [<<"customer">>], type => text},
      value => #{path => [<<"cents">>], type => i64}, reduce => '_sum'}.

design(Version, Views) ->
    barrel_design_test_util:design(<<"rd">>, Version, Views).

install(Config, Version, View) ->
    {ok, _} = barrel_design:install(?config(db, Config), design(Version, #{<<"by_customer">> => View}),
                                    modules(Config)),
    ok = wait_caught_up(?config(db, Config), ?V).

sale(I) -> sale(I, lists:nth(1 + I rem 4, ?CUSTOMERS), I).

sale(I, Customer, Cents) ->
    #{<<"id">> => iolist_to_binary(io_lib:format("s~6..0B", [I])), <<"type">> => <<"sale">>,
      <<"customer">> => Customer, <<"cents">> => Cents}.

seed(Db, Docs) ->
    [{ok, _} | _] = lists:append([barrel_docdb:put_docs(Db, C) || C <- chunks(Docs, 500)]),
    ok.

chunks([], _) -> [];
chunks(L, N) when length(L) =< N -> [L];
chunks(L, N) -> {A, B} = lists:split(N, L), [A | chunks(B, N)].

totals(Docs) ->
    lists:sort(maps:to_list(lists:foldl(fun(#{<<"customer">> := C, <<"cents">> := V}, Acc) ->
        maps:update_with(C, fun(X) -> X + V end, V, Acc)
    end, #{}, Docs))).

groups(Db, Opts) ->
    {ok, G, _} = barrel_design:query(Db, ?V, Opts#{group_level => exact, limit => 1000}),
    lists:sort([{K, V} || #{key := K, value := V} <- G]).

past() -> erlang:monotonic_time(millisecond) - 1.

%%====================================================================
%% Roles
%%====================================================================

one_binary_both_roles(Config) ->
    Db = ?config(db, Config),
    Docs = [sale(I) || I <- lists:seq(1, 300)],
    ok = seed(Db, Docs),
    ok = install(Config, 1, wasm_view(Config, #{export => <<"reduce">>})),
    ?assertEqual(totals(Docs), groups(Db, #{})),
    %% the same totals as the built-in reducer
    {ok, [#{value := Total}], _} = barrel_design:query(Db, ?V, #{}),
    ?assertEqual(lists:sum([C || #{<<"cents">> := C} <- Docs]), Total).

wrong_role_imports_trap(Config) ->
    Db = ?config(db, Config),
    Doc = sale(1, <<"Ada">>, 5),
    {ok, #{docs := [#{error := {import_not_allowed, map, output}}]}} =
        barrel_design:preview((wasm_view(Config, none))#{map => #{module => ?config(digest, Config),
                                                                   export => <<"map_output">>,
                                                                   fields => []}},
                              modules(Config), [Doc], #{}),
    ok = seed(Db, [Doc, sale(2, <<"Ada">>, 7)]),
    ok = install(Config, 1, wasm_view(Config, #{export => <<"reduce_field">>})),
    {error, {reduce_failed, <<"Ada">>, {import_not_allowed, reduce, field}}} =
        barrel_design:query(Db, ?V, #{group_level => exact}).

max_reducer(Config) ->
    Db = ?config(db, Config),
    Docs = [sale(I, lists:nth(1 + I rem 4, ?CUSTOMERS), (I * 37) rem 1000) || I <- lists:seq(1, 400)],
    ok = seed(Db, Docs),
    ok = install(Config, 1, native_view(Config, <<"max">>)),
    Want = lists:sort(maps:to_list(lists:foldl(fun(#{<<"customer">> := C, <<"cents">> := V}, Acc) ->
        maps:update_with(C, fun(X) -> max(X, V) end, V, Acc)
    end, #{}, Docs))),
    ?assertEqual(Want, groups(Db, #{})).

byte_rule_at_install(Config) ->
    Db = ?config(db, Config),
    View = (native_view(Config, <<"reduce">>))#{limits => #{max_reduce_bytes => 100}},
    {error, {invalid_limit, <<"by_customer">>, max_reduce_bytes, 100}} =
        barrel_design:install(Db, design(1, #{<<"by_customer">> => View}), modules(Config)).

%%====================================================================
%% Group bounds
%%====================================================================

%% One group of 10,000 values in leaves of at most 4: complete, within
%% the guest-call bound of the request.
large_group_bounded(Config) ->
    Db = ?config(db, Config),
    Docs = [sale(I, <<"Ada">>, I rem 100) || I <- lists:seq(1, 10000)],
    ok = seed(Db, Docs),
    ok = install(Config, 1, (native_view(Config, <<"reduce">>))#{limits => #{max_reduce_values => 4}}),
    Calls0 = guest_calls(),
    %% the bounds are checked, not the speed: a deadline any node meets
    {ok, [#{key := null, value := Total}], _} =
        barrel_design:query(Db, ?V, #{max_scan => 100000, timeout_ms => 120000}),
    ?assertEqual(lists:sum([C || #{<<"cents">> := C} <- Docs]), Total),
    Calls = guest_calls() - Calls0,
    ?assert(Calls =< 2 * 10000),
    ?assert(Calls >= 10000 div 4).

%% A scan budget inside the group: each request combines to one partial,
%% carried in a token of at most 8 KiB; the pages add up.
scan_stop_carries_partial(Config) ->
    Db = ?config(db, Config),
    Docs = [sale(I, <<"Ada">>, I) || I <- lists:seq(1, 3000)],
    ok = seed(Db, Docs),
    ok = install(Config, 1, native_view(Config, <<"reduce">>)),
    {Pages, Rows} = scan_pages(Db, #{max_scan => 500}, undefined, 0, []),
    ?assert(Pages >= 6),
    ?assertEqual([#{key => null, value => lists:sum(lists:seq(1, 3000))}], Rows).

scan_pages(Db, Opts, Cont, N, Acc) ->
    O = case Cont of undefined -> Opts; _ -> Opts#{continuation => Cont} end,
    case barrel_design:query(Db, ?V, O) of
        {ok, Rows, #{continuation := C}} ->
            ?assert(byte_size(C) =< 8192),
            scan_pages(Db, Opts, C, N + 1, Acc ++ Rows);
        {ok, Rows, _} ->
            {N + 1, Acc ++ Rows}
    end.

%% Requests cut by a very short deadline, inside groups and between
%% them, resumed until done: every group exactly once, with its total.
deadline_inside_groups(Config) ->
    Db = ?config(db, Config),
    Docs = [sale(I) || I <- lists:seq(1, 4000)],
    ok = seed(Db, Docs),
    ok = install(Config, 1, (native_view(Config, <<"reduce">>))#{limits => #{max_reduce_values => 8}}),
    {Got, Cut} = timed_pages(Db, undefined, 2, [], 0),
    ?assert(Cut > 0),
    ?assertEqual(totals(Docs), lists:sort([{K, V} || #{key := K, value := V} <- Got])).

timed_pages(Db, Cont, Ms, Acc, Cut) ->
    O0 = #{group_level => exact, limit => 1000, timeout_ms => Ms},
    O = case Cont of undefined -> O0; _ -> O0#{continuation => Cont} end,
    case barrel_design:query(Db, ?V, O) of
        {ok, Rows, #{continuation := C}} -> timed_pages(Db, C, Ms, Acc ++ Rows, Cut);
        {ok, Rows, _} -> {Acc ++ Rows, Cut};
        {error, {timeout, #{rows := Rows, continuation := C}}} ->
            timed_pages(Db, C, Ms, Acc ++ Rows, Cut + 1);
        {error, {timeout, #{rows := Rows}}} ->
            %% no progress: the same position again, with a fresh budget
            timed_pages(Db, Cont, Ms * 2, Acc ++ Rows, Cut)
    end.

%% A request whose deadline has passed reads one row and finishes no
%% group: no continuation, and the group it was in.
no_progress_no_continuation(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, [sale(I, <<"Ada">>, I) || I <- lists:seq(1, 50)]),
    ok = install(Config, 1, native_view(Config, <<"reduce">>)),
    {error, {timeout, #{rows := [], group := <<"Ada">>} = T}} =
        barrel_design:query(Db, ?V, #{group_level => exact, deadline => past()}),
    ?assertNot(maps:is_key(continuation, T)).

empty_range(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, [sale(I) || I <- lists:seq(1, 20)]),
    ok = install(Config, 1, native_view(Config, <<"reduce">>)),
    {ok, [], _} = barrel_design:query(Db, ?V, #{key => <<"Nobody">>, group_level => exact}).

%% A native value too large for a Wasm reducer fails that document's
%% map; a view with a built-in reducer keeps the row.
native_values_bounded(Config) ->
    Db = ?config(db, Config),
    Long = binary:copy(<<"x">>, 300),
    Doc = #{<<"id">> => <<"n1">>, <<"type">> => <<"sale">>, <<"customer">> => <<"Ada">>,
            <<"note">> => Long},
    {ok, _} = barrel_docdb:put_doc(Db, Doc),
    Noted = #{select => ?SELECT, key => #{path => [<<"customer">>], type => text},
              value => #{path => [<<"note">>], type => text}},
    {ok, _} = barrel_design:install(Db, design(1, #{
        <<"by_customer">> => Noted#{reduce => #{module => ?config(digest, Config),
                                                export => <<"first">>}},
        <<"counted">> => Noted#{reduce => '_count'}}), modules(Config)),
    ok = wait_caught_up(Db, ?V),
    ok = wait_caught_up(Db, {<<"rd">>, <<"counted">>}),
    {ok, #{errors := 1}} = barrel_design:status(Db, ?V),
    {ok, [], _} = barrel_design:query(Db, ?V, #{reduce => false}),
    {ok, [#{value := Long}], _} = barrel_design:query(Db, {<<"rd">>, <<"counted">>},
                                                     #{reduce => false}).

oversized_output_fails(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, [sale(I, <<"Ada">>, 5) || I <- lists:seq(1, 10)]),
    ok = install(Config, 1, (native_view(Config, <<"reduce">>))#{limits => #{max_value_bytes => 1}}),
    {error, {reduce_failed, <<"Ada">>, value_too_large}} =
        barrel_design:query(Db, ?V, #{group_level => exact}).

%%====================================================================
%% Deadlines and resumption through BQL
%%====================================================================

rows_bql() ->
    <<"SELECT v.id, v.key, v.value FROM view('rd', 'by_customer') AS v">>.

%% What barrel:query_fold/5 runs for a registered source.
fold(Db, Bql, Opts, Fun, Acc) ->
    {ok, Plan} = barrel_bql:compile(Bql),
    barrel_bql_exec:fold(Db, Plan, Opts, Fun, Acc).

%% One fold, no caller timeout, a small read_timeout_ms: a callback that
%% outlives it on the first page gets nothing from the second.
one_deadline_per_fold(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, [sale(I) || I <- lists:seq(1, 300)]),
    %% a budget a loaded machine meets for one page, outlived by the callback
    ok = install(Config, 1, (sum_view())#{limits => #{read_timeout_ms => 1000}}),
    {timeout, Seen, #{continuation := C}} = fold(Db, rows_bql(), #{chunk_size => 50},
        fun(_, N) when N =:= 49 -> timer:sleep(1100), {ok, N + 1};
           (_, N) -> {ok, N + 1} end, 0),
    ?assertEqual(50, Seen),
    {ok, Rest, _} = barrel_docdb:query(Db, rows_bql(), #{continuation => C, chunk_size => 1000,
                                                         timeout_ms => 30000}),
    ?assertEqual(250, length(Rest)).

%% A retry with only the returned token completes the read: the token
%% carries no deadline (the first call's is long past), the retry gets
%% the view's own, and no row comes twice.
fresh_budget_on_resume(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, [sale(I) || I <- lists:seq(1, 200)]),
    ok = install(Config, 1, sum_view()),
    {ok, All, _} = barrel_docdb:query(Db, rows_bql(), #{chunk_size => 1000}),
    {timeout, Part, #{continuation := C}} = fold(Db, rows_bql(), #{chunk_size => 40,
                                                                   timeout_ms => 1000},
        fun(R, Acc) when length(Acc) =:= 30 -> timer:sleep(1100), {ok, [R | Acc]};
           (R, Acc) -> {ok, [R | Acc]} end, []),
    {ok, Rest, _} = fold(Db, rows_bql(), #{chunk_size => 40, continuation => C},
                         fun(R, Acc) -> {ok, [R | Acc]} end, []),
    ?assertEqual(All, lists:reverse(Part) ++ lists:reverse(Rest)).

%% `stop' after row 10, then a write into the unread part of the page:
%% the continuation resumes at row 11 of the first snapshot. On a first
%% page of 100 and on an only page of 50.
stop_resumes_after_row(Config) ->
    stop_case(Config, stop, 11).

%% `stop_before' on row 11: resumes at row 11 itself.
stop_before_resumes_at_row(Config) ->
    stop_case(Config, stop_before, 11).

stop_case(Config, How, ResumeAt) ->
    lists:foreach(fun(Total) ->
        Db = <<(?config(db, Config))/binary, "_", (integer_to_binary(Total))/binary>>,
        {ok, _} = barrel_docdb:create_db(Db),
        try
            ok = seed(Db, [sale(I, <<"Ada">>, I) || I <- lists:seq(1, Total)]),
            ok = install([{db, Db} | Config], 1, sum_view()),
            {ok, Before, _} = barrel_docdb:query(Db, rows_bql(), #{chunk_size => 1000}),
            Fun = case How of
                stop -> fun(R, Acc) when length(Acc) =:= 9 -> {stop, [R | Acc]};
                           (R, Acc) -> {ok, [R | Acc]} end;
                stop_before -> fun(_R, Acc) when length(Acc) =:= 10 -> {stop_before, Acc};
                                  (R, Acc) -> {ok, [R | Acc]} end
            end,
            {ok, Seen, #{continuation := C}} =
                fold(Db, rows_bql(), #{chunk_size => 100}, Fun, []),
            ?assertEqual(10, length(Seen)),
            %% a row that sorts among the page's unread rows
            Mid = iolist_to_binary(io_lib:format("s~6..0Bb", [Total div 2])),
            {ok, _} = barrel_docdb:put_doc(Db, (sale(0, <<"Ada">>, 1))#{<<"id">> => Mid}),
            ok = wait_caught_up(Db, ?V),
            {ok, Rest, _} = barrel_docdb:query(Db, rows_bql(),
                                               #{continuation => C, chunk_size => 1000}),
            ?assertEqual(lists:nth(ResumeAt, Before), hd(Rest)),
            ?assertEqual(Before, lists:reverse(Seen) ++ Rest)
        after
            _ = barrel_design:uninstall(Db, <<"rd">>),
            barrel_docdb:delete_db(Db)
        end
    end, [100, 50]).

streaming_timeout_resumes(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, [sale(I) || I <- lists:seq(1, 120)]),
    ok = install(Config, 1, sum_view()),
    {ok, All, _} = barrel_docdb:query(Db, rows_bql(), #{chunk_size => 1000}),
    {error, {timeout, #{rows := Rows, continuation := C}}} =
        barrel_docdb:query(Db, rows_bql(), #{chunk_size => 1000, deadline => past()}),
    {ok, Rest, _} = barrel_docdb:query(Db, rows_bql(), #{continuation => C, chunk_size => 1000}),
    ?assertEqual(All, Rows ++ Rest).

materializing_timeout_no_token(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, [sale(I) || I <- lists:seq(1, 120)]),
    ok = install(Config, 1, sum_view()),
    lists:foreach(fun(Bql) ->
        {error, {timeout, T}} = barrel_docdb:query(Db, Bql, #{deadline => past()}),
        ?assertNot(maps:is_key(continuation, T))
    end, [<<"SELECT v.key, v.value FROM view('rd', 'by_customer', group_level => 1) AS v "
            "ORDER BY v.value">>,
          <<"SELECT k FROM view('rd', 'by_customer') AS v, UNNEST(v.key) AS k">>]).

%%====================================================================
%% Preview
%%====================================================================

%% A native map with a reducer in another module, and a Wasm map whose
%% module also reduces.
preview_shapes(Config) ->
    Docs = [sale(I) || I <- lists:seq(1, 60)],
    {ok, #{docs := PerDoc, groups := Groups}} =
        barrel_design:preview(native_view(Config, <<"reduce">>), modules(Config), Docs, #{}),
    ?assertEqual(60, length([ok || #{rows := [_]} <- PerDoc])),
    ?assertEqual(totals(Docs), lists:sort([{K, V} || #{key := K, value := V} <- Groups])),
    {ok, #{groups := Groups2}} =
        barrel_design:preview(wasm_view(Config, #{export => <<"reduce">>}), modules(Config), Docs,
                              #{group_level => 0}),
    ?assertEqual([#{key => null, value => lists:sum([C || #{<<"cents">> := C} <- Docs])}], Groups2).

%% Counting its inputs depends on how values are split and combined;
%% keeping the first value does not, values coming in index order.
preview_catches_partition_dependence(Config) ->
    Docs = [sale(I) || I <- lists:seq(1, 100)],
    {error, {inconsistent_reduce, _, _}} =
        barrel_design:preview(native_view(Config, <<"count">>), modules(Config), Docs, #{}),
    {ok, #{groups := First}} =
        barrel_design:preview(native_view(Config, <<"first">>), modules(Config), Docs, #{}),
    ?assertEqual(4, length(First)).

preview_limits(Config) ->
    {error, {too_many_docs, 1001, 1000}} =
        barrel_design:preview(sum_view(), #{}, [sale(I) || I <- lists:seq(1, 1001)], #{}),
    {ok, #{docs := [_]}} = barrel_design:preview(sum_view(), #{}, [sale(1)], #{}),
    _ = Config,
    ok.

%%====================================================================
%% Inputs and module lifetime
%%====================================================================

input_caps_before_encoding(Config) ->
    Db = ?config(db, Config),
    ok = meck:new(wasm, [passthrough]),
    ok = meck:new(crypto, [unstick, passthrough]),
    Big = binary:copy(<<"(module)">>, 5 * 1024 * 1024 div 8 + 1),
    Design = design(1, #{<<"by_customer">> => native_view(Config, <<"reduce">>)}),
    {error, {input_too_large, module, _, 4194304}} =
        barrel_design:install(Db, Design, #{<<1:256>> => {wat, Big}}),
    Many = maps:from_list([{<<I:256>>, <<"x">>} || I <- lists:seq(1, 17)]),
    {error, {input_too_large, modules, 17, 16}} = barrel_design:install(Db, Design, Many),
    Self = self(),
    ?assertEqual([], [C || {P, {wasm, encode, _}, _} = C <- meck:history(wasm), P =:= Self]),
    ?assertEqual([], [C || {P, {crypto, hash, _}, _} = C <- meck:history(crypto), P =:= Self]).

%% A view's reducer changes: a read that began on the old generation
%% keeps its reducer to the end; new reads use the new one.
reducer_upgrade_keeps_cursor(Config) ->
    Db = ?config(db, Config),
    Docs = [sale(I) || I <- lists:seq(1, 200)],
    ok = seed(Db, Docs),
    ok = install(Config, 1, native_view(Config, <<"reduce">>)),
    {ok, First, #{continuation := C, generation := 1}} =
        barrel_design:query(Db, ?V, #{group_level => exact, limit => 1}),
    {ok, _} = barrel_design:install(Db, design(2, #{<<"by_customer">> => native_view(Config, <<"max">>)}),
                                    modules(Config)),
    ok = wait_until(fun() ->
        case barrel_design:status(Db, ?V) of
            {ok, #{generation := 2, status := complete} = S} -> not maps:is_key(rebuilding, S);
            _ -> false
        end
    end, 20000),
    Rest = pages(Db, #{group_level => exact, limit => 1}, C, []),
    ?assertEqual(totals(Docs), lists:sort([{K, V} || #{key := K, value := V} <- First ++ Rest])),
    {ok, [#{value := Max} | _], #{generation := 2}} =
        barrel_design:query(Db, ?V, #{group_level => exact}),
    ?assert(Max =< 200).

pages(Db, Opts, C, Acc) ->
    case barrel_design:query(Db, ?V, Opts#{continuation => C}) of
        {ok, Rows, #{continuation := C1}} -> pages(Db, Opts, C1, Acc ++ Rows);
        {ok, Rows, _} -> Acc ++ Rows
    end.

%% A native map with a Wasm reducer, replaced by a design without one:
%% the reducer's bytes stay while a cursor still reads with it.
gc_keeps_cursor_modules(Config) ->
    Db = ?config(db, Config),
    D = ?config(digest, Config),
    ok = seed(Db, [sale(I) || I <- lists:seq(1, 100)]),
    ok = install(Config, 1, native_view(Config, <<"reduce">>)),
    {ok, _, #{continuation := C}} = barrel_design:query(Db, ?V, #{group_level => exact, limit => 1}),
    {ok, _} = barrel_design:install(Db, design(2, #{<<"by_customer">> => sum_view()}), #{}),
    ok = wait_until(fun() ->
        case barrel_design:status(Db, ?V) of
            {ok, #{generation := 2, status := complete} = S} -> not maps:is_key(rebuilding, S);
            _ -> false
        end
    end, 20000),
    %% another install runs the module collection again
    {ok, _} = barrel_design:install(Db, design(3, #{<<"by_customer">> => sum_view()}), #{}),
    {ok, _} = barrel_design_catalog:module_bytes(Db, D),
    [_ | _] = pages(Db, #{group_level => exact, limit => 1}, C, []),
    {ok, _} = barrel_design:install(Db, design(4, #{<<"by_customer">> => sum_view()}), #{}),
    {error, not_found} = barrel_design_catalog:module_bytes(Db, D).

sum_reads_run_no_guest(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, [sale(I) || I <- lists:seq(1, 100)]),
    ok = install(Config, 1, sum_view()),
    Calls = guest_calls(),
    _ = groups(Db, #{}),
    {ok, _, _} = barrel_docdb:query(Db, <<"SELECT v.key, v.value FROM view('rd', 'by_customer', "
                                          "group_level => 1) AS v">>),
    ?assertEqual(Calls, guest_calls()).
