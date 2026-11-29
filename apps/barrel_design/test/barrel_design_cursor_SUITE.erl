%% Pinned read cursors: every page of a read comes from the first page's
%% snapshot, tokens resume only their own read, scans stop on expired
%% rows, and cursors expire, are evicted, and survive a generation switch.
-module(barrel_design_cursor_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([paged_subtotals_stay_on_checkpoint/1, single_page_pin/1, token_refusals/1,
         timing_options_outside_hash/1, expired_rows_bound_scans/1, eviction/1, expiry/1,
         crosses_generation_switch/1, release_early/1, switch_leaves_no_old_keys/1,
         leftover_generations_swept/1, late_pin_after_withdrawal/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [invoice/5, wait_caught_up/2, wait_until/2]).

-define(V, {<<"ar">>, <<"open">>}).
-define(SELECT, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>).
-define(CUSTOMERS, [<<"Ada">>, <<"Bea">>, <<"Cy">>, <<"Dee">>, <<"Eve">>]).

all() ->
    [paged_subtotals_stay_on_checkpoint, single_page_pin, token_refusals,
     timing_options_outside_hash, expired_rows_bound_scans, eviction, expiry,
     crosses_generation_switch, release_early, switch_leaves_no_old_keys,
     leftover_generations_swept, late_pin_after_withdrawal].

init_per_suite(Config) ->
    ok = barrel_design_test_util:start(Config,
                                       #{publisher => barrel_design_test_util:self_publisher()}),
    Config.

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(Case, Config) ->
    Db = <<"cu_", (atom_to_binary(Case))/binary>>,
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    [{db, Db} | Config].

end_per_testcase(_Case, Config) ->
    Db = ?config(db, Config),
    [application:unset_env(barrel_design, K) || K <- [max_cursors, cursor_ttl_ms]],
    _ = barrel_design:uninstall(Db, <<"ar">>),
    _ = barrel_docdb:delete_db(Db),
    ok.

design(Version, Select) ->
    barrel_design_test_util:design(<<"ar">>, Version, #{<<"open">> => #{
        select => Select,
        key => [#{path => [<<"customer">>], type => text, category => true},
                #{path => [<<"due_on">>], type => text}],
        value => #{sum => [<<"line_cents">>]}, reduce => '_sum'}}).

inv(I) ->
    invoice(integer_to_binary(I), lists:nth(1 + I rem 5, ?CUSTOMERS), <<"open">>,
            iolist_to_binary(io_lib:format("2026-12-~2..0B", [1 + I rem 28])), [I]).

seed(Db, N) ->
    [{ok, _} = barrel_docdb:put_doc(Db, inv(I)) || I <- lists:seq(1, N)],
    {ok, _} = barrel_design:install(Db, design(1, ?SELECT), #{}),
    ok = wait_caught_up(Db, ?V).

pages(Db, Opts) ->
    pages(Db, Opts, barrel_design:query(Db, ?V, Opts), []).

pages(Db, Opts, {ok, Rows, #{continuation := C}}, Acc) ->
    pages(Db, Opts, barrel_design:query(Db, ?V, Opts#{continuation => C}), Acc ++ Rows);
pages(_Db, _Opts, {ok, Rows, _}, Acc) ->
    Acc ++ Rows.

totals(Db) ->
    {ok, G, _} = barrel_design:query(Db, ?V, #{group_level => 1, limit => 100}),
    G.

%%====================================================================
%% Cases
%%====================================================================

%% Invoices move between customers while a grouped read pages through
%% them one customer at a time: the pages still add up to the totals at
%% the first page's checkpoint.
paged_subtotals_stay_on_checkpoint(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 200),
    Before = totals(Db),
    {ok, First, #{continuation := C0, checkpoint := Cp}} =
        barrel_design:query(Db, ?V, #{group_level => 1, limit => 1}),
    [begin
         {ok, D} = barrel_docdb:get_doc(Db, integer_to_binary(I)),
         {ok, _} = barrel_docdb:put_doc(Db, D#{<<"customer">> => <<"Ada">>})
     end || I <- lists:seq(1, 200, 3)],
    ok = wait_caught_up(Db, ?V),
    ?assertNotEqual(Before, totals(Db)),
    {ok, _, #{checkpoint := Cp}} = Second =
        barrel_design:query(Db, ?V, #{group_level => 1, limit => 1, continuation => C0}),
    {ok, Second1, _} = Second,
    Rest = pages(Db, #{group_level => 1, limit => 1}, Second, []),
    ?assertEqual(Before, First ++ Rest),
    ?assertEqual(Second1, lists:sublist(Rest, 1)).

%% A read that fits one page, pinned: its page start replays it after a
%% write into its range.
single_page_pin(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 20),
    Opts = #{reduce => false, key_prefix => [<<"Bea">>], pin => true},
    {ok, Rows, #{page_start := Start} = Meta} = barrel_design:query(Db, ?V, Opts),
    ?assertNot(maps:is_key(continuation, Meta)),
    {ok, _} = barrel_docdb:put_doc(Db, invoice(<<"new">>, <<"Bea">>, <<"open">>,
                                               <<"2026-12-01">>, [1])),
    ok = wait_caught_up(Db, ?V),
    {ok, Again, _} = barrel_design:query(Db, ?V, Opts#{continuation => Start}),
    ?assertEqual(Rows, Again),
    {ok, Now, _} = barrel_design:query(Db, ?V, maps:remove(pin, Opts)),
    ?assertEqual(length(Rows) + 1, length(Now)).

token_refusals(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 50),
    Opts = #{reduce => false, limit => 5},
    {ok, _, #{continuation := C}} = barrel_design:query(Db, ?V, Opts),
    <<V, Mac:32/binary, Body/binary>> = C,
    Flipped = <<V, Mac/binary, (binary:part(Body, 0, byte_size(Body) - 1))/binary,
                (binary:last(Body) bxor 1)>>,
    {error, invalid_continuation} = barrel_design:query(Db, ?V, Opts#{continuation => Flipped}),
    {error, invalid_continuation} = barrel_design:query(Db, ?V, Opts#{continuation => <<"x">>}),
    %% another read of the same view
    {error, invalid_continuation} =
        barrel_design:query(Db, ?V, Opts#{continuation => C, key_prefix => [<<"Ada">>]}),
    {error, invalid_continuation} =
        barrel_design:query(Db, ?V, #{reduce => true, continuation => C}),
    %% another view or database
    {ok, _} = barrel_docdb:create_db(<<Db/binary, "_other">>),
    try
        ok = seed(<<Db/binary, "_other">>, 5),
        {error, invalid_continuation} =
            barrel_design:query(<<Db/binary, "_other">>, ?V, Opts#{continuation => C})
    after
        _ = barrel_design:uninstall(<<Db/binary, "_other">>, <<"ar">>),
        barrel_docdb:delete_db(<<Db/binary, "_other">>)
    end,
    %% a token from before a restart: another secret
    ok = barrel_design_token:init(),
    {error, invalid_continuation} = barrel_design:query(Db, ?V, Opts#{continuation => C}).

timing_options_outside_hash(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 50),
    {ok, R1, #{continuation := C}} = barrel_design:query(Db, ?V, #{reduce => false, limit => 5}),
    {ok, R2, _} = barrel_design:query(Db, ?V, #{reduce => false, limit => 7, timeout_ms => 3000,
                                                 max_scan => 1000, continuation => C}),
    ?assertEqual(5, length(R1)),
    ?assertEqual(7, length(R2)),
    All = pages(Db, #{reduce => false, limit => 1000}),
    ?assertEqual(lists:sublist(All, 12), R1 ++ R2).

%% Expired rows count against max_scan, for rows and for groups: a range
%% of expired rows is crossed in bounded pages.
expired_rows_bound_scans(Config) ->
    Db = ?config(db, Config),
    {ok, _} = barrel_design:install(Db, design(1, ?SELECT), #{}),
    Expires = erlang:system_time(millisecond) + 300,
    [{ok, _} = barrel_docdb:put_doc(Db, inv(I), #{expires_at => Expires}) || I <- lists:seq(1, 40)],
    ok = wait_caught_up(Db, ?V),
    ok = wait_until(fun() -> erlang:system_time(millisecond) > Expires end, 2000),
    lists:foreach(fun(Opts) ->
        {Pages, Rows} = count_pages(Db, Opts#{max_scan => 10}, undefined, 0, []),
        ?assertEqual([], Rows),
        ?assert(Pages >= 4)
    end, [#{reduce => false, limit => 100}, #{group_level => 1, limit => 100}]).

count_pages(Db, Opts, Cont, N, Acc) ->
    O = case Cont of undefined -> Opts; _ -> Opts#{continuation => Cont} end,
    case barrel_design:query(Db, ?V, O) of
        {ok, Rows, #{continuation := C}} -> count_pages(Db, Opts, C, N + 1, Acc ++ Rows);
        {ok, Rows, _} -> {N + 1, Acc ++ Rows}
    end.

eviction(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 50),
    ok = application:set_env(barrel_design, max_cursors, 3),
    Tokens = [begin
                  {ok, _, #{continuation := C}} =
                      barrel_design:query(Db, ?V, #{reduce => false, limit => 2}),
                  C
              end || _ <- lists:seq(1, 4)],
    [Oldest | Live] = Tokens,
    {error, stale_cursor} = barrel_design:query(Db, ?V, #{reduce => false, limit => 2,
                                                          continuation => Oldest}),
    [{ok, _, _} = barrel_design:query(Db, ?V, #{reduce => false, limit => 2, continuation => T})
     || T <- Live].

expiry(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 20),
    ok = application:set_env(barrel_design, cursor_ttl_ms, 100),
    {ok, _, #{continuation := C}} = barrel_design:query(Db, ?V, #{reduce => false, limit => 2}),
    %% watched without reading it, which would keep it in use
    ok = wait_until(fun() -> held(Db) =:= 0 end, 5000),
    {error, stale_cursor} =
        barrel_design:query(Db, ?V, #{reduce => false, limit => 2, continuation => C}).

held(Db) ->
    ets:select_count(barrel_design_cursors, [{{'_', Db, '_', '_', '_', '_', '_', '_', '_', '_'}, [], [true]}]).

%% A read that started before a rebuild keeps reading its generation to
%% the end, consistently, while new reads get the new one.
crosses_generation_switch(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 100),
    Opts = #{reduce => false, limit => 10},
    Old = pages(Db, #{reduce => false, limit => 1000}),
    {ok, First, #{continuation := C, generation := 1}} = barrel_design:query(Db, ?V, Opts),
    {ok, _} = barrel_design:install(Db, design(2, <<?SELECT/binary, " AND customer = 'Ada'">>), #{}),
    ok = wait_until(fun() ->
        case barrel_design:status(Db, ?V) of
            {ok, #{generation := 2, status := complete} = S} -> not maps:is_key(rebuilding, S);
            _ -> false
        end
    end, 20000),
    Rest = pages(Db, Opts, barrel_design:query(Db, ?V, Opts#{continuation => C}), []),
    ?assertEqual(Old, First ++ Rest),
    {ok, _, #{generation := 2}} = barrel_design:query(Db, ?V, Opts).

release_early(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 20),
    {ok, _, #{continuation := C}} = barrel_design:query(Db, ?V, #{reduce => false, limit => 2}),
    ok = barrel_design:release_cursor(Db, C),
    {error, stale_cursor} = barrel_design:query(Db, ?V, #{reduce => false, limit => 2,
                                                          continuation => C}),
    ok = barrel_design:release_cursor(Db, C).

%%====================================================================
%% Retired generations
%%====================================================================

vid() -> barrel_design_index:view_id(<<"ar">>, <<"open">>).

store(Db) ->
    {ok, #{store := Store}} = barrel_design_dbs:lookup(Db),
    Store.

%% Keys and values of one generation, read in the live store.
gen_kvs(Store, G) ->
    lists:append([lists:reverse(barrel_design_store:fold(Store, L, U,
                                                         fun(K, V, A) -> {ok, [{K, V} | A]} end,
                                                         [], undefined))
                   || {L, U} <- barrel_design_index:generation_ranges(vid(), G)]).

switched(Db, G) ->
    wait_until(fun() ->
        case barrel_design:status(Db, ?V) of
            {ok, #{generation := G, status := complete} = S} -> not maps:is_key(rebuilding, S);
            _ -> false
        end
    end, 20000).

%% A switch deletes the old generation in the batch that makes the new
%% one current, while a reader pinned before it still reads the old
%% rows from its snapshot.
switch_leaves_no_old_keys(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 100),
    Opts = #{reduce => false, limit => 10},
    Old = pages(Db, #{reduce => false, limit => 1000}),
    {ok, First, #{continuation := C, generation := 1}} = barrel_design:query(Db, ?V, Opts),
    {ok, _} = barrel_design:install(Db, design(2, <<?SELECT/binary, " AND customer = 'Ada'">>), #{}),
    ok = switched(Db, 2),
    ?assertEqual([], gen_kvs(store(Db), 1)),
    Rest = pages(Db, Opts, barrel_design:query(Db, ?V, Opts#{continuation => C}), []),
    ?assertEqual(Old, First ++ Rest).

%% Keys of a generation the state no longer names, as a crash between a
%% switch's state write and its deletes left them with earlier code (all
%% three ranges, or only the rows): gone once the view opens again.
leftover_generations_swept(Config) ->
    Db = ?config(db, Config),
    ok = seed(Db, 40),
    Gen1 = gen_kvs(store(Db), 1),
    Rows = [KV || {<<"r", _/binary>>, _} = KV <- Gen1],
    ?assertNotEqual([], Rows),
    {ok, _} = barrel_design:install(Db, design(2, <<?SELECT/binary, " AND customer = 'Ada'">>), #{}),
    ok = switched(Db, 2),
    Want = pages(Db, #{reduce => false, limit => 1000}),
    lists:foreach(fun(Leftover) ->
        {ok, Inst} = barrel_docdb:db_instance_id(Db),
        ok = sys:suspend(barrel_design_dbs),
        {ok, #{pid := W}} = barrel_design_dbs:lookup(Db),
        ok = gen_server:stop(W),
        {ok, Env} = barrel_docdb:store_env(Db),
        {ok, Store} = barrel_design_store:open(barrel_design_store:instance_dir(Db, Inst), Env),
        ok = barrel_design_store:write(Store, [{put, K, V} || {K, V} <- Leftover]),
        ?assertNotEqual([], gen_kvs(Store, 1)),
        ok = barrel_design_store:close(Store),
        ok = sys:resume(barrel_design_dbs),
        {ok, _} = barrel_design_dbs:ensure(Db, restore),
        ok = switched(Db, 2),
        ?assertEqual([], gen_kvs(store(Db), 1)),
        ?assertEqual(Want, pages(Db, #{reduce => false, limit => 1000}))
    end, [Gen1, Rows]).

%% A first page scanned before a withdrawal pins after it, once the same
%% name and version were installed again in the same database (same
%% process, view id and generation 1): the pin is refused, so the old
%% snapshot never pairs with the new installation. A token saved before
%% the withdrawal answers stale_cursor.
late_pin_after_withdrawal(Config) ->
    Db = ?config(db, Config),
    [{ok, _} = barrel_docdb:put_doc(Db, inv(I)) || I <- lists:seq(1, 20)],
    {ok, _} = barrel_design:install(Db, design(1, ?SELECT), #{}, #{publish => true}),
    ok = wait_caught_up(Db, ?V),
    {ok, _, #{continuation := Saved}} = barrel_design:query(Db, ?V, #{reduce => false, limit => 2}),
    {ok, #{pid := Worker}} = barrel_design_dbs:lookup(Db),
    Self = self(),
    Once = atomics:new(1, []),
    ok = meck:new(barrel_design_cursor, [passthrough, no_link]),
    ok = meck:expect(barrel_design_cursor, pin, fun(W, I, Vid, G, Snap, Mods, Act) ->
        case atomics:compare_exchange(Once, 1, 0, 1) of
            ok -> Self ! {pinning, self()}, receive go -> ok end;
            _ -> ok
        end,
        meck:passthrough([W, I, Vid, G, Snap, Mods, Act])
    end),
    try
        Reader = spawn(fun() ->
            Self ! {read, self(), barrel_design:query(Db, ?V, #{reduce => false, limit => 2})}
        end),
        receive {pinning, Reader} -> ok after 10000 -> error(no_pin) end,
        ok = barrel_design:uninstall(Db, <<"ar">>, #{withdraw => true}),
        {ok, _} = barrel_design:install(Db, design(1, ?SELECT), #{}),
        ok = wait_caught_up(Db, ?V),
        %% the same database process, view id and generation number
        {ok, #{pid := Worker}} = barrel_design_dbs:lookup(Db),
        {ok, #{generation := 1, status := complete}} = barrel_design:status(Db, ?V),
        Before = held(Db),
        Reader ! go,
        ?assertEqual({error, {unknown_view, <<"ar">>, <<"open">>}},
                     receive {read, Reader, R} -> R after 10000 -> error(no_answer) end),
        ?assertEqual(Before, held(Db))
    after
        meck:unload(barrel_design_cursor)
    end,
    ?assertEqual({error, stale_cursor},
                 barrel_design:query(Db, ?V, #{reduce => false, limit => 2, continuation => Saved})).
