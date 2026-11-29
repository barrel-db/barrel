%% Views with `build => on_first_read': no guest call and no feed read
%% until a query, refresh or wait starts them; started ones resume after
%% a restart and never-started ones stay dormant.
-module(barrel_design_first_use_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([dormant_until_read/1, query_starts/1, refresh_starts/1, wait_for_starts/1,
         restart_keeps_state/1, eager_by_default/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [guest/1, invoice/5, wait_caught_up/2, wait_until/2,
                                  guest_calls/0]).

-define(V, {<<"ar">>, <<"open">>}).
-define(SELECT, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>).

all() ->
    [dormant_until_read, query_starts, refresh_starts, wait_for_starts, restart_keeps_state,
     eager_by_default].

init_per_suite(Config) ->
    ok = barrel_design_test_util:start(Config, #{discover_ms => 100}),
    Config.

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(Case, Config) ->
    Db = <<"fu_", (atom_to_binary(Case))/binary>>,
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    [{ok, _} | _] = barrel_docdb:put_docs(Db, [inv(I) || I <- lists:seq(1, 100)]),
    [{db, Db} | Config].

end_per_testcase(_Case, Config) ->
    Db = ?config(db, Config),
    _ = barrel_design:uninstall(Db, <<"ar">>),
    _ = barrel_docdb:delete_db(Db),
    ok.

design(Build) ->
    Wasm = guest("open_by_customer.wasm"),
    D = crypto:hash(sha256, Wasm),
    {barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
         select => ?SELECT, build => Build,
         map => #{module => D, fields => [{[<<"customer">>], text}, {[<<"due_on">>], text},
                                         {[<<"line_cents">>], {array, i64}}]},
         key => [#{type => text, category => true}, #{type => text}],
         value => #{type => i64}, reduce => '_sum'}}), #{D => Wasm}}.

install(Db, Build) ->
    {Design, Modules} = design(Build),
    {ok, _} = barrel_design:install(Db, Design, Modules),
    ok.

inv(I) ->
    invoice(integer_to_binary(I), lists:nth(1 + I rem 3, [<<"Ada">>, <<"Bea">>, <<"Cy">>]),
            <<"open">>, <<"2026-12-01">>, [I]).

total() -> lists:sum(lists:seq(1, 100)).

%% Feed reads of Db while Fun runs, counted by a call trace: mocking
%% barrel_docdb would reload a module every running view calls.
feed_reads(Db, Fun) ->
    S = trace:session_create(?MODULE, self(), []),
    try
        1 = trace:function(S, {barrel_docdb, read_feed, 3}, [{[Db, '_', '_'], [], []}], [global]),
        _ = trace:process(S, all, true, [call]),
        Fun(),
        Ref = erlang:trace_delivered(all),
        receive {trace_delivered, all, Ref} -> ok end
    after
        trace:session_destroy(S)
    end,
    count_reads(0).

count_reads(N) ->
    receive {trace, _, call, {barrel_docdb, read_feed, _}} -> count_reads(N + 1)
    after 0 -> N
    end.

status(Db) ->
    {ok, #{status := S}} = barrel_design:status(Db, ?V),
    S.

%%====================================================================
%% Cases
%%====================================================================

dormant_until_read(Config) ->
    Db = ?config(db, Config),
    Calls = guest_calls(),
    Reads = feed_reads(Db, fun() ->
        ok = install(Db, on_first_read),
        timer:sleep(500),
        ?assertEqual(dormant, status(Db))
    end),
    ?assertEqual(Calls, guest_calls()),
    ?assertEqual(0, Reads).

query_starts(Config) ->
    Db = ?config(db, Config),
    ok = install(Db, on_first_read),
    {error, {building, _}} = barrel_design:query(Db, ?V, #{}),
    ok = wait_caught_up(Db, ?V),
    {ok, [#{value := V}], _} = barrel_design:query(Db, ?V, #{}),
    ?assertEqual(total(), V).

refresh_starts(Config) ->
    Db = ?config(db, Config),
    ok = install(Db, on_first_read),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, [#{value := V}], _} = barrel_design:query(Db, ?V, #{}),
    ?assertEqual(total(), V).

wait_for_starts(Config) ->
    Db = ?config(db, Config),
    ok = install(Db, on_first_read),
    {ok, Target} = barrel_docdb:db_observed_version(Db),
    {ok, [#{value := V}], _} = barrel_design:query(Db, ?V, #{freshness => {wait_for, Target},
                                                         timeout_ms => 5000}),
    ?assertEqual(total(), V).

%% A started view resumes after a restart; a never-started one, in
%% another database, stays dormant.
restart_keeps_state(Config) ->
    Db = ?config(db, Config),
    Lazy = <<Db/binary, "_lazy">>,
    {ok, _} = barrel_docdb:create_db(Lazy),
    [{ok, _} | _] = barrel_docdb:put_docs(Lazy, [inv(I) || I <- lists:seq(1, 10)]),
    try
        ok = install(Db, on_first_read),
        ok = install(Lazy, on_first_read),
        {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
        ok = application:stop(barrel_design),
        {ok, _} = barrel_docdb:put_doc(Db, inv(101)),
        {ok, _} = application:ensure_all_started(barrel_design),
        Calls = guest_calls(),
        ok = wait_until(fun() -> barrel_design_dbs:lookup(Db) =/= {error, not_found} end, 5000),
        ok = wait_until(fun() -> barrel_design_dbs:lookup(Lazy) =/= {error, not_found} end, 5000),
        ok = wait_caught_up(Db, ?V),
        {ok, [#{value := V}], _} = barrel_design:query(Db, ?V, #{}),
        ?assertEqual(total() + 101, V),
        timer:sleep(300),
        ?assertEqual(dormant, status(Lazy)),
        %% only the started view's new document was mapped
        ?assertEqual(Calls + 1, guest_calls())
    after
        _ = barrel_design:uninstall(Lazy, <<"ar">>),
        barrel_docdb:delete_db(Lazy)
    end.

eager_by_default(Config) ->
    Db = ?config(db, Config),
    ok = install(Db, eager),
    ok = wait_caught_up(Db, ?V),
    ?assertEqual(complete, status(Db)).
