%% Index maintenance: no readers, repeated keys, category moves, TTL,
%% bulk, replicated and winner changes, writes during a backfill, native
%% and Wasm equivalence, definition changes with readers in flight, and
%% the read options. Every check compares the index with a clean
%% recomputation over the database's live documents.
-module(barrel_design_index_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([indexes_without_readers/1, repeated_keys/1, keys_move_between_categories/1,
         ttl_expiry/1, bulk_replicated_and_winner_changes/1, writes_during_backfill/1,
         native_and_wasm_agree/1, failed_map_removes_rows/1, timeout_holds_batch/1,
         timeout_stalls_view/1, caption_edit_reuses_index/1,
         selector_edit_rebuilds/1, upgrade_with_readers_in_flight/1, read_options/1,
         grouped_scan_budget/1, install_rules/1, encrypted_rows/1, install_from_wat/1,
         corrected_version_replaces_stalled/1, stalled_loop_replaced/1,
         two_failing_generations_back_off/1, idle_view_does_not_write/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [invoice/5, all_rows/2, recompute/2, recompute/3,
                                  normalized_view/2, wait_caught_up/2, guest_calls/0, guest/1]).

-define(SELECT, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>).
-define(V, {<<"ar">>, <<"open">>}).

all() ->
    [indexes_without_readers, repeated_keys, keys_move_between_categories, ttl_expiry,
     bulk_replicated_and_winner_changes, writes_during_backfill, native_and_wasm_agree,
     failed_map_removes_rows, timeout_holds_batch, timeout_stalls_view,
     caption_edit_reuses_index, selector_edit_rebuilds,
     upgrade_with_readers_in_flight, read_options, grouped_scan_budget, install_rules,
     encrypted_rows, install_from_wat, corrected_version_replaces_stalled,
     stalled_loop_replaced, two_failing_generations_back_off, idle_view_does_not_write].

init_per_suite(Config) ->
    ok = barrel_design_test_util:start(Config),
    Config.

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(Case, Config) ->
    Db = <<"ix_", (atom_to_binary(Case))/binary>>,
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    [{db, Db} | Config].

end_per_testcase(_Case, Config) ->
    Db = ?config(db, Config),
    {ok, Designs} = barrel_design:list(Db),
    [ok = barrel_design:uninstall(Db, N) || N <- maps:keys(Designs)],
    _ = barrel_docdb:delete_db(Db),
    ok.

%%====================================================================
%% Designs used here
%%====================================================================

native_design(Version) ->
    native_design(Version, ?SELECT, #{}).

native_design(Version, Select, Extra) ->
    barrel_design_test_util:design(<<"ar">>, Version, #{<<"open">> => maps:merge(#{
        select => Select,
        key => [#{path => [<<"customer">>], type => text, category => true},
                #{path => [<<"due_on">>], type => text}],
        value => #{sum => [<<"line_cents">>]}, reduce => '_sum'}, Extra)}).

install_native(Db) ->
    {ok, _} = barrel_design:install(Db, native_design(1), #{}).

check(Db, Design) ->
    ok = wait_caught_up(Db, ?V),
    Want = recompute(Db, normalized_view(Design, <<"open">>)),
    {ok, Got} = all_rows(Db, ?V),
    ?assertEqual(Want, Got),
    Got.

seed(Db, N) ->
    [{ok, _} = barrel_docdb:put_doc(Db, inv(I)) || I <- lists:seq(1, N)],
    ok.

inv(I) ->
    Status = case I rem 5 of 0 -> <<"paid">>; _ -> <<"open">> end,
    invoice(integer_to_binary(I), lists:nth(1 + I rem 3, [<<"Ada">>, <<"Bea">>, <<"Cy">>]),
            Status, iolist_to_binary(io_lib:format("2026-12-~2..0B", [1 + I rem 28])),
            [100 + I, -10]).

%%====================================================================
%% Cases
%%====================================================================

%% Installed over existing documents, then written and deleted with no
%% reader: the view catches up on its own (observed through status).
indexes_without_readers(Config) ->
    Db = ?config(db, Config),
    seed(Db, 30),
    install_native(Db),
    [{ok, _} = barrel_docdb:put_doc(Db, inv(I)) || I <- lists:seq(31, 40)],
    {ok, #{<<"_rev">> := Rev}} = barrel_docdb:get_doc(Db, <<"3">>),
    {ok, _} = barrel_docdb:delete_doc(Db, <<"3">>, #{rev => Rev}),
    Rows = check(Db, native_design(1)),
    ?assertEqual(31, length(Rows)).

%% One document emits the same key twice: two rows, and an update
%% replaces both instead of adding to them.
repeated_keys(Config) ->
    Db = ?config(db, Config),
    Wasm = guest("dup.wasm"),
    D = crypto:hash(sha256, Wasm),
    Design = barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
        select => <<"SELECT * FROM db WHERE type = 'tag'">>,
        map => #{module => D, fields => [{[<<"tag">>], text}]},
        key => #{type => text}, value => #{type => i64}, reduce => '_count'}}),
    {ok, _} = barrel_design:install(Db, Design, #{D => Wasm}),
    {ok, #{<<"rev">> := R1}} = barrel_docdb:put_doc(Db, #{<<"id">> => <<"t1">>, <<"type">> => <<"tag">>,
                                                           <<"tag">> => <<"x">>}),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, [#{id := <<"t1">>, key := <<"x">>, value := 1}, #{id := <<"t1">>, key := <<"x">>, value := 1}]} =
        all_rows(Db, ?V),
    {ok, [#{key := null, value := 2}], _} = barrel_design:query(Db, ?V, #{}),
    {ok, #{<<"rev">> := R2}} = barrel_docdb:put_doc(Db, #{<<"id">> => <<"t1">>, <<"_rev">> => R1,
                                                           <<"type">> => <<"tag">>, <<"tag">> => <<"y">>}),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, [#{key := <<"y">>}, #{key := <<"y">>}]} = all_rows(Db, ?V),
    {ok, _} = barrel_docdb:delete_doc(Db, <<"t1">>, #{rev => R2}),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, []} = all_rows(Db, ?V),
    %% no rows, no group (as CouchDB)
    {ok, [], _} = barrel_design:query(Db, ?V, #{}).

keys_move_between_categories(Config) ->
    Db = ?config(db, Config),
    install_native(Db),
    {ok, #{<<"rev">> := R}} = barrel_docdb:put_doc(Db, invoice(<<"m">>, <<"Ada">>, <<"open">>,
                                                               <<"2026-12-01">>, [700])),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, [#{key := [<<"Ada">>], value := 700}], _} = barrel_design:query(Db, ?V, #{group_level => 1}),
    {ok, _} = barrel_docdb:put_doc(Db, (invoice(<<"m">>, <<"Bea">>, <<"open">>, <<"2026-12-02">>, [700]))#{<<"_rev">> => R}),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, [#{key := [<<"Bea">>], value := 700}], _} = barrel_design:query(Db, ?V, #{group_level => 1}),
    {ok, [], _} = barrel_design:query(Db, ?V, #{key_prefix => [<<"Ada">>], reduce => false}),
    check(Db, native_design(1)).

%% An expired document leaves the rows and totals at once, before any
%% sweeper runs; a sweep then deletes its rows.
ttl_expiry(Config) ->
    Db = ?config(db, Config),
    install_native(Db),
    Expires = erlang:system_time(millisecond) + 300,
    {ok, _} = barrel_docdb:put_doc(Db, invoice(<<"t">>, <<"Ada">>, <<"open">>, <<"2026-12-01">>, [5]),
                                   #{expires_at => Expires}),
    {ok, _} = barrel_docdb:put_doc(Db, invoice(<<"k">>, <<"Ada">>, <<"open">>, <<"2026-12-02">>, [7])),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, [#{key := [<<"Ada">>], value := 12}], _} = barrel_design:query(Db, ?V, #{group_level => 1}),
    ok = barrel_design_test_util:wait_until(fun() -> erlang:system_time(millisecond) > Expires end, 2000),
    {ok, [#{key := [<<"Ada">>], value := 7}], _} = barrel_design:query(Db, ?V, #{group_level => 1}),
    {ok, [#{id := <<"k">>}]} = all_rows(Db, ?V),
    {ok, 1} = barrel_docdb:sweep_ttl(Db),
    check(Db, native_design(1)).

bulk_replicated_and_winner_changes(Config) ->
    Db = ?config(db, Config),
    install_native(Db),
    Docs = [inv(I) || I <- lists:seq(1, 12)],
    [{ok, _} | _] = barrel_docdb:put_docs(Db, Docs),
    check(Db, native_design(1)),
    %% a replicated arrival
    {Tok, VV} = remote_version(<<"peer_a">>),
    {ok, _, _} = barrel_docdb:put_version(Db, invoice(<<"r">>, <<"Cy">>, <<"open">>,
                                                      <<"2026-12-09">>, [33]), Tok, VV, false),
    check(Db, native_design(1)),
    %% a concurrent version: the winner may change, the view follows it
    {Tok2, VV2} = remote_version(<<"peer_b">>),
    {ok, _, _} = barrel_docdb:put_version(Db, invoice(<<"r">>, <<"Ada">>, <<"open">>,
                                                      <<"2026-12-10">>, [44]), Tok2, VV2, false),
    check(Db, native_design(1)),
    %% resolve the conflict to the loser's body
    {ok, #{<<"_rev">> := Winner}} = barrel_docdb:get_doc(Db, <<"r">>),
    Loser = case Winner of Tok -> Tok2; _ -> Tok end,
    {ok, _} = barrel_docdb:resolve_conflict(Db, <<"r">>, Winner, {choose, Loser}),
    check(Db, native_design(1)).

%% Writes, updates and deletes race the initial backfill.
writes_during_backfill(Config) ->
    Db = ?config(db, Config),
    seed(Db, 1500),
    Self = self(),
    Writer = spawn_link(fun() ->
        rand:seed(exsss, {1, 2, 3}),
        lists:foreach(fun(N) ->
            I = rand:uniform(1500),
            Id = integer_to_binary(I),
            case barrel_docdb:get_doc(Db, Id) of
                {ok, Doc} when N rem 7 =:= 0 ->
                    {ok, _} = barrel_docdb:delete_doc(Db, Id, #{rev => maps:get(<<"_rev">>, Doc)});
                {ok, Doc} ->
                    {ok, _} = barrel_docdb:put_doc(Db, Doc#{<<"customer">> => <<"Di">>,
                                                            <<"status">> => <<"open">>});
                {error, not_found} ->
                    {ok, _} = barrel_docdb:put_doc(Db, inv(I))
            end
        end, lists:seq(1, 400)),
        Self ! {done, self()}
    end),
    install_native(Db),
    receive {done, Writer} -> ok end,
    check(Db, native_design(1)).

%% A native projection and an equivalent WAT map give the same rows as
%% documents enter, leave and move categories.
native_and_wasm_agree(Config) ->
    Db = ?config(db, Config),
    Wasm = guest("by_customer.wasm"),
    D = crypto:hash(sha256, Wasm),
    Select = <<"SELECT * FROM db WHERE type = 'sale'">>,
    Design = barrel_design_test_util:design(<<"sales">>, 1, #{
        <<"native">> => #{select => Select, key => #{path => [<<"customer">>], type => text},
                          value => #{path => [<<"cents">>], type => i64}, reduce => '_sum'},
        <<"wasm">> => #{select => Select,
                        map => #{module => D, fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
                        key => #{type => text}, value => #{type => i64}, reduce => '_sum'}}),
    {ok, _} = barrel_design:install(Db, Design, #{D => Wasm}),
    Sale = fun(Id, C, Cents) -> #{<<"id">> => Id, <<"type">> => <<"sale">>,
                                  <<"customer">> => C, <<"cents">> => Cents} end,
    Steps = [
        fun() -> [{ok, _} = barrel_docdb:put_doc(Db, Sale(integer_to_binary(I), lists:nth(1 + I rem 2, [<<"Ada">>, <<"Bea">>]), I * 10 - 25))
                  || I <- lists:seq(1, 20)] end,
        fun() -> update(Db, <<"3">>, #{<<"customer">> => <<"Cy">>}) end,
        fun() -> update(Db, <<"4">>, #{<<"type">> => <<"refund">>}) end,
        fun() -> update(Db, <<"4">>, #{<<"type">> => <<"sale">>, <<"cents">> => -5}) end,
        fun() -> update(Db, <<"5">>, #{<<"cents">> => <<"oops">>}) end,
        fun() -> {ok, #{<<"_rev">> := R}} = barrel_docdb:get_doc(Db, <<"6">>),
                 {ok, _} = barrel_docdb:delete_doc(Db, <<"6">>, #{rev => R}) end
    ],
    lists:foreach(fun(Step) ->
        Step(),
        {ok, _} = barrel_design:refresh(Db, {<<"sales">>, <<"native">>}, #{timeout_ms => 5000}),
        {ok, _} = barrel_design:refresh(Db, {<<"sales">>, <<"wasm">>}, #{timeout_ms => 5000}),
        {ok, N} = all_rows(Db, {<<"sales">>, <<"native">>}),
        {ok, W} = all_rows(Db, {<<"sales">>, <<"wasm">>}),
        ?assertEqual(N, W),
        {ok, NG, _} = barrel_design:query(Db, {<<"sales">>, <<"native">>}, #{group_level => 1}),
        {ok, WG, _} = barrel_design:query(Db, {<<"sales">>, <<"wasm">>}, #{group_level => 1}),
        ?assertEqual(NG, WG)
    end, Steps).

%% A map that fails on a new revision removes the document's old rows
%% and records the error; a corrected revision indexes again.
failed_map_removes_rows(Config) ->
    Db = ?config(db, Config),
    Wasm = guest("by_customer.wasm"),
    D = crypto:hash(sha256, Wasm),
    Design = barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
        select => <<"SELECT * FROM db WHERE type = 'sale'">>,
        map => #{module => D, fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
        key => #{type => text}, value => #{type => i64}, reduce => '_sum',
        limits => #{max_field_bytes => 64}}}),
    {ok, _} = barrel_design:install(Db, Design, #{D => Wasm}),
    {ok, #{<<"rev">> := R1}} = barrel_docdb:put_doc(Db, #{<<"id">> => <<"s">>, <<"type">> => <<"sale">>,
                                                           <<"customer">> => <<"Ada">>, <<"cents">> => 9}),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, [#{value := 9}]} = all_rows(Db, ?V),
    {ok, #{<<"rev">> := R2}} = barrel_docdb:put_doc(Db, #{<<"id">> => <<"s">>, <<"_rev">> => R1,
        <<"type">> => <<"sale">>, <<"customer">> => binary:copy(<<"A">>, 200), <<"cents">> => 9}),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, []} = all_rows(Db, ?V),
    {ok, #{errors := 1}} = barrel_design:status(Db, ?V),
    {ok, _} = barrel_docdb:put_doc(Db, #{<<"id">> => <<"s">>, <<"_rev">> => R2,
        <<"type">> => <<"sale">>, <<"customer">> => <<"Bea">>, <<"cents">> => 4}),
    {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
    {ok, [#{key := <<"Bea">>, value := 4}]} = all_rows(Db, ?V),
    {ok, #{errors := 0}} = barrel_design:status(Db, ?V).

%% A call cut by timeout_ms says nothing about the document: the batch
%% is held, not applied, and once a retry passes every row is there,
%% the timed-out document's included, with no error recorded.
timeout_holds_batch(Config) ->
    Db = ?config(db, Config),
    seed(Db, 20),
    Self = self(),
    Left = counters:new(1, []),
    ok = counters:put(Left, 1, 2),
    ok = meck:new(barrel_design_guest, [passthrough]),
    try
        ok = meck:expect(barrel_design_guest, run, fun(H, Spec, Docs, Opts) ->
            Results = meck:passthrough([H, Spec, Docs, Opts]),
            case counters:get(Left, 1) of
                0 -> Results;
                _ ->
                    ok = counters:sub(Left, 1, 1),
                    Self ! timed_out,
                    [case Doc of #{<<"id">> := <<"1">>} -> {error, timeout}; _ -> R end
                     || {Doc, R} <- lists:zip(Docs, Results)]
            end
        end),
        {Design, Modules} = zig_design(),
        {ok, _} = barrel_design:install(Db, Design, Modules),
        %% the status call is served once the held pass has finished
        receive timed_out -> ok end,
        {ok, #{stalled := #{id := <<"1">>}, errors := 0, status := building,
               checkpoint := #{last_seq := <<0:96>>}}} = barrel_design:status(Db, ?V),
        ok = wait_caught_up(Db, ?V),
        {ok, Rows} = all_rows(Db, ?V),
        ?assertEqual(16, length(Rows)),
        ?assert(lists:any(fun(#{id := Id}) -> Id =:= <<"1">> end, Rows)),
        {ok, St} = barrel_design:status(Db, ?V),
        ?assertMatch(#{errors := 0}, St),
        ?assertNot(maps:is_key(stalled, St))
    after
        ok = barrel_design:uninstall(Db, <<"ar">>),
        meck:unload(barrel_design_guest)
    end.

%% A document whose call always outruns timeout_ms holds the view before
%% it, retried with a growing pause and no error recorded; the view moves
%% on once the document no longer reaches the map.
timeout_stalls_view(Config) ->
    Db = ?config(db, Config),
    Wasm = guest("loop.wasm"),
    D = crypto:hash(sha256, Wasm),
    Design = barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
        select => ?SELECT, map => #{module => D, fields => []},
        key => #{type => text}, value => #{type => i64},
        limits => #{fuel => 10000000, timeout_ms => 1}}}),
    {ok, _} = barrel_design:install(Db, Design, #{D => Wasm}),
    ok = wait_caught_up(Db, ?V),
    {ok, #{checkpoint := Cp0}} = barrel_design:status(Db, ?V),
    {ok, #{<<"rev">> := Rev}} = barrel_docdb:put_doc(Db, inv(1)),
    ok = barrel_design_test_util:wait_until(fun() ->
        case barrel_design:status(Db, ?V) of
            {ok, #{stalled := #{id := <<"1">>, attempts := N}}} -> N >= 3;
            _ -> false
        end
    end, 20000),
    {ok, #{errors := 0, checkpoint := Cp0}} = barrel_design:status(Db, ?V),
    {ok, _} = barrel_docdb:put_doc(Db, (inv(1))#{<<"status">> => <<"paid">>, <<"_rev">> => Rev}),
    ok = wait_caught_up(Db, ?V),
    {ok, St} = barrel_design:status(Db, ?V),
    ?assertMatch(#{errors := 0}, St),
    ?assertNot(maps:is_key(stalled, St)).

zig_design() ->
    zig_design(1, #{}).

%% The Zig map at a version with its own limits: the fuel makes each
%% version's signature, and lets a test tell their calls apart.
zig_design(Version, Limits) ->
    Wasm = guest("open_by_customer.wasm"),
    D = crypto:hash(sha256, Wasm),
    {barrel_design_test_util:design(<<"ar">>, Version, #{<<"open">> => #{
         select => ?SELECT,
         map => #{module => D, fields => [{[<<"customer">>], text}, {[<<"due_on">>], text},
                                         {[<<"line_cents">>], {array, i64}}]},
         key => [#{type => text, category => true}, #{type => text}],
         value => #{type => i64}, reduce => '_sum', limits => Limits}}), #{D => Wasm}}.

%% Calls of the generation whose limits carry Fuel time out on invoice 1.
timeout_for_fuel(Fuels) ->
    ok = meck:new(barrel_design_guest, [passthrough]),
    ok = meck:expect(barrel_design_guest, run, fun(H, Spec, Docs, Opts) ->
        Results = meck:passthrough([H, Spec, Docs, Opts]),
        case lists:member(maps:get(fuel, maps:get(limits, Spec)), Fuels) of
            true ->
                [case Doc of #{<<"id">> := <<"1">>} -> {error, timeout}; _ -> R end
                 || {Doc, R} <- lists:zip(Docs, Results)];
            false ->
                Results
        end
    end).

stalled_at_least(Db, N) ->
    barrel_design_test_util:wait_until(fun() ->
        case barrel_design:status(Db, ?V) of
            {ok, #{stalled := #{attempts := A}}} -> A >= N;
            _ -> false
        end
    end, 20000).

%% v1 times out on invoice 1, so its current generation is held. v2,
%% whose map succeeds there, builds beside it and takes over, with no
%% document change and no restart.
corrected_version_replaces_stalled(Config) ->
    Db = ?config(db, Config),
    ok = timeout_for_fuel([1000000]),
    try
        {D1, M1} = zig_design(1, #{fuel => 1000000}),
        {ok, _} = barrel_design:install(Db, D1, M1),
        ok = wait_caught_up(Db, ?V),
        {ok, _} = barrel_docdb:put_doc(Db, inv(1)),
        ok = stalled_at_least(Db, 2),
        {D2, M2} = zig_design(2, #{fuel => 2000000}),
        {ok, _} = barrel_design:install(Db, D2, M2),
        {ok, #{last_seq := Seq} = Target} = barrel_docdb:db_observed_version(Db),
        {ok, Rows, _} = barrel_design:query(Db, ?V, #{freshness => {wait_for, Target},
                                                      timeout_ms => 15000, reduce => false}),
        ?assert(lists:any(fun(#{id := Id}) -> Id =:= <<"1">> end, Rows)),
        {ok, St} = barrel_design:status(Db, ?V),
        #{version := 2, signature := Sig, checkpoint := #{last_seq := Cp}} = St,
        ?assertEqual(binary:encode_hex(barrel_design_manifest:signature(
                         normalized_view(D2, <<"open">>)), lowercase), Sig),
        ?assert(Cp >= Seq),
        ?assertNot(maps:is_key(stalled, St))
    after
        meck:unload(barrel_design_guest)
    end.

%% The same with a real guest that never returns, replaced by a native
%% map.
stalled_loop_replaced(Config) ->
    Db = ?config(db, Config),
    Wasm = guest("loop.wasm"),
    D = crypto:hash(sha256, Wasm),
    Loop = barrel_design_test_util:design(<<"ar">>, 1, #{<<"open">> => #{
        select => ?SELECT, map => #{module => D, fields => []},
        key => #{type => text}, value => #{type => i64},
        limits => #{fuel => 10000000, timeout_ms => 1}}}),
    {ok, _} = barrel_design:install(Db, Loop, #{D => Wasm}),
    ok = wait_caught_up(Db, ?V),
    {ok, _} = barrel_docdb:put_doc(Db, inv(1)),
    ok = stalled_at_least(Db, 2),
    {ok, _} = barrel_design:install(Db, native_design(2), #{}),
    {ok, Target} = barrel_docdb:db_observed_version(Db),
    {ok, [_ | _], _} = barrel_design:query(Db, ?V, #{freshness => {wait_for, Target},
                                                     timeout_ms => 15000, reduce => false}),
    check(Db, native_design(2)),
    {ok, St} = barrel_design:status(Db, ?V),
    ?assertMatch(#{version := 2}, St),
    ?assertNot(maps:is_key(stalled, St)).

%% Both generations time out on invoice 1: each backs off on its own.
%% Reaching a fourth attempt takes at least 100 + 200 + 400 ms after the
%% moment before its first could have happened.
two_failing_generations_back_off(Config) ->
    Db = ?config(db, Config),
    ok = timeout_for_fuel([1000000, 2000000]),
    try
        {D1, M1} = zig_design(1, #{fuel => 1000000}),
        {ok, _} = barrel_design:install(Db, D1, M1),
        ok = wait_caught_up(Db, ?V),
        T0 = erlang:monotonic_time(millisecond),
        {ok, _} = barrel_docdb:put_doc(Db, inv(1)),
        ok = stalled_at_least(Db, 1),
        T1 = erlang:monotonic_time(millisecond),
        {D2, M2} = zig_design(2, #{fuel => 2000000}),
        {ok, _} = barrel_design:install(Db, D2, M2),
        ok = barrel_design_test_util:wait_until(fun() ->
            case barrel_design:status(Db, ?V) of
                {ok, #{stalled := #{attempts := A}}} -> A >= 4;
                _ -> false
            end
        end, 20000),
        ?assert(erlang:monotonic_time(millisecond) - T0 >= 700),
        ok = barrel_design_test_util:wait_until(fun() ->
            case barrel_design:status(Db, ?V) of
                {ok, #{rebuilding := #{stalled := #{attempts := A}}}} -> A >= 4;
                _ -> false
            end
        end, 20000),
        ?assert(erlang:monotonic_time(millisecond) - T1 >= 700),
        {ok, #{stalled := #{attempts := Ac}, rebuilding := #{stalled := #{attempts := Ab}}}} =
            barrel_design:status(Db, ?V),
        ?assert(Ac >= 4 andalso Ab >= 4)
    after
        meck:unload(barrel_design_guest)
    end.

caption_edit_reuses_index(Config) ->
    Db = ?config(db, Config),
    seed(Db, 20),
    install_native(Db),
    check(Db, native_design(1)),
    {ok, #{generation := 1}} = barrel_design:status(Db, ?V),
    Titled = native_design(2, ?SELECT, #{title => <<"Open invoices">>,
        key => [#{path => [<<"customer">>], type => text, category => true, title => <<"Client">>},
                #{path => [<<"due_on">>], type => text, title => <<"Due">>}]}),
    {ok, #{outcome := installed, version := 2}} = barrel_design:install(Db, Titled, #{}),
    {ok, #{generation := 1, version := 2}} = barrel_design:status(Db, ?V),
    {ok, #{outcome := unchanged}} = barrel_design:install(Db, Titled, #{}),
    check(Db, Titled).

selector_edit_rebuilds(Config) ->
    Db = ?config(db, Config),
    seed(Db, 20),
    install_native(Db),
    check(Db, native_design(1)),
    Paid = native_design(2, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'paid'">>, #{}),
    {ok, _} = barrel_design:install(Db, Paid, #{}),
    Rows = check(Db, Paid),
    ?assertEqual(4, length(Rows)),
    {ok, #{generation := 2}} = barrel_design:status(Db, ?V).

%% Readers page through the view while a new definition builds and
%% takes over: every page of a read comes from one generation, a cursor
%% that crosses the switch keeps its own, and the new rows match the new
%% design.
upgrade_with_readers_in_flight(Config) ->
    Db = ?config(db, Config),
    seed(Db, 400),
    install_native(Db),
    check(Db, native_design(1)),
    Self = self(),
    Readers = [spawn_link(fun() -> Self ! {reader, self(), read_loop(Db, #{}, 0)} end)
               || _ <- lists:seq(1, 4)],
    Counted = native_design(2, ?SELECT, #{reduce => '_count'}),
    {ok, _} = barrel_design:install(Db, Counted, #{}),
    check(Db, Counted),
    [R ! stop || R <- Readers],
    Results = [receive {reader, R, Res} -> Res end || R <- Readers],
    ct:pal("reader outcomes: ~p", [Results]),
    [?assert(is_map(Res)) || Res <- Results],
    {ok, #{generation := 2}} = barrel_design:status(Db, ?V),
    {ok, [#{key := null, value := 320}], _} = barrel_design:query(Db, ?V, #{}).

%% Each page's generation is recorded; an expired cursor restarts the scan.
read_loop(Db, Seen, Pages) ->
    receive stop -> Seen#{pages => Pages}
    after 0 ->
        case barrel_design:query(Db, ?V, #{reduce => false, limit => 50}) of
            {ok, _, #{generation := G} = M} ->
                read_pages(Db, M, G, Seen#{G => true}, Pages + 1);
            {error, _} ->
                read_loop(Db, Seen, Pages)
        end
    end.

read_pages(Db, #{continuation := C}, G, Seen, Pages) ->
    case barrel_design:query(Db, ?V, #{reduce => false, limit => 50, continuation => C}) of
        {ok, _, #{generation := G} = M} -> read_pages(Db, M, G, Seen, Pages + 1);
        {ok, _, #{generation := Other}} -> error({mixed_generations, G, Other});
        {error, stale_cursor} -> read_loop(Db, Seen#{stale => true}, Pages)
    end;
read_pages(Db, _M, _G, Seen, Pages) ->
    read_loop(Db, Seen, Pages).

read_options(Config) ->
    Db = ?config(db, Config),
    seed(Db, 60),
    install_native(Db),
    All = check(Db, native_design(1)),
    Q = fun(O) -> {ok, R, _} = barrel_design:query(Db, ?V, O#{reduce => false, limit => 1000}), R end,
    Keyed = fun(F) -> [R || #{key := K} = R <- All, F(K)] end,
    ?assertEqual(Keyed(fun([C, _]) -> C =:= <<"Bea">> end), Q(#{key_prefix => [<<"Bea">>]})),
    [#{key := K1} | _] = All,
    ?assertEqual(Keyed(fun(K) -> K =:= K1 end), Q(#{key => K1})),
    S = [<<"Ada">>, <<"2026-12-10">>], E = [<<"Bea">>, <<"2026-12-05">>],
    ?assertEqual(Keyed(fun(K) -> K >= S andalso K =< E end), Q(#{start_key => S, end_key => E})),
    ?assertEqual(Keyed(fun(K) -> K >= S andalso K < E end),
                 Q(#{start_key => S, end_key => E, inclusive_end => false})),
    %% exact groups and totals
    {ok, Exact, _} = barrel_design:query(Db, ?V, #{group_level => exact, limit => 1000}),
    ?assertEqual(length(lists:usort([K || #{key := K} <- All])), length(Exact)),
    {ok, [#{value := Total}], _} = barrel_design:query(Db, ?V, #{}),
    ?assertEqual(lists:sum([V || #{value := V} <- All]), Total),
    %% errors
    {error, {invalid_limit, 0}} = barrel_design:query(Db, ?V, #{limit => 0}),
    {error, invalid_continuation} = barrel_design:query(Db, ?V, #{continuation => <<"x">>}),
    {error, {invalid_key, 1.5}} = barrel_design:query(Db, ?V, #{key => 1.5}),
    {error, {unknown_view, <<"ar">>, <<"nope">>}} = barrel_design:query(Db, {<<"ar">>, <<"nope">>}, #{}),
    {error, denied} = barrel_design:query(Db, ?V, #{authorize => fun(_) -> {error, denied} end}),
    {error, denied} = barrel_design:refresh(Db, ?V, #{authorize => fun(_) -> {error, denied} end}).

%% A group larger than one call's scan budget is totalled across calls.
grouped_scan_budget(Config) ->
    Db = ?config(db, Config),
    seed(Db, 90),
    install_native(Db),
    All = check(Db, native_design(1)),
    Want = lists:foldl(fun(#{key := [C, _], value := V}, Acc) ->
        maps:update_with(C, fun(X) -> X + V end, V, Acc)
    end, #{}, All),
    Got = groups(Db, #{group_level => 1, max_scan => 7, limit => 1}, []),
    ?assertEqual(lists:sort(maps:to_list(Want)), lists:sort([{K, V} || #{key := [K], value := V} <- Got])).

groups(Db, Opts, Acc) ->
    case barrel_design:query(Db, ?V, Opts) of
        {ok, Rows, #{continuation := C}} -> groups(Db, Opts#{continuation => C}, Acc ++ Rows);
        {ok, Rows, _} -> Acc ++ Rows
    end.

install_rules(Config) ->
    Db = ?config(db, Config),
    install_native(Db),
    {ok, #{outcome := unchanged}} = barrel_design:install(Db, native_design(1), #{}),
    {error, {version_conflict, <<"ar">>, 1}} =
        barrel_design:install(Db, native_design(1, <<"SELECT * FROM db WHERE type = 'x'">>, #{}), #{}),
    {ok, _} = barrel_design:install(Db, native_design(3), #{}),
    {error, {stale_version, <<"ar">>, 3}} = barrel_design:install(Db, native_design(2), #{}),
    Wasm = guest("by_customer.wasm"),
    D = crypto:hash(sha256, Wasm),
    WasmDesign = fun(Digest) -> barrel_design_test_util:design(<<"w">>, 1, #{<<"v">> => #{
        select => <<"SELECT * FROM db">>,
        map => #{module => Digest, fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
        key => #{type => text}, value => #{type => i64}}}) end,
    {error, {missing_module, _}} = barrel_design:install(Db, WasmDesign(D), #{}),
    {error, {digest_mismatch, _}} = barrel_design:install(Db, WasmDesign(D), #{D => <<Wasm/binary, 0>>}),
    {ok, _} = barrel_design:install(Db, WasmDesign(D), #{D => Wasm}),
    %% stored bytes need not be sent again
    {ok, #{outcome := unchanged}} = barrel_design:install(Db, WasmDesign(D), #{}),
    {ok, #{<<"ar">> := #{version := 3}, <<"w">> := #{version := 1}}} = barrel_design:list(Db),
    ok = barrel_design:uninstall(Db, <<"w">>),
    {error, not_found} = barrel_design:uninstall(Db, <<"w">>),
    {ok, []} = barrel_design_catalog:modules(Db).

%% A view installed from WAT gives the rows of the same view installed
%% from the wasm-tools binary; the key must be the digest of the
%% canonical encoding.
install_from_wat(Config) ->
    Db = ?config(db, Config),
    Wat = guest("by_customer.wat"),
    {ok, WatD, _} = barrel_design:module({wat, Wat}),
    Bin = guest("by_customer.wasm"),
    BinD = crypto:hash(sha256, Bin),
    View = fun(D) -> #{select => <<"SELECT * FROM db WHERE type = 'sale'">>,
                       map => #{module => D, fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
                       key => #{type => text}, value => #{type => i64}, reduce => '_sum'} end,
    Design = barrel_design_test_util:design(<<"sales">>, 1,
        #{<<"from_wat">> => View(WatD), <<"from_wasm">> => View(BinD)}),
    {error, {digest_mismatch, _}} = barrel_design:install(Db, Design, #{BinD => {wat, Wat}, WatD => Bin}),
    {error, {invalid_module, wat, _}} = barrel_design:install(Db, Design, #{WatD => {wat, <<"(module">>}}),
    {ok, _} = barrel_design:install(Db, Design, #{WatD => {wat, Wat}, BinD => Bin}),
    [{ok, _} = barrel_docdb:put_doc(Db, #{<<"id">> => integer_to_binary(I), <<"type">> => <<"sale">>,
                                          <<"customer">> => lists:nth(1 + I rem 3, [<<"Ada">>, <<"Bea">>, <<"Cy">>]),
                                          <<"cents">> => I * 7 - 20})
     || I <- lists:seq(1, 25)],
    [{ok, _} = barrel_design:refresh(Db, {<<"sales">>, V}, #{timeout_ms => 5000})
     || V <- [<<"from_wat">>, <<"from_wasm">>]],
    {ok, A} = all_rows(Db, {<<"sales">>, <<"from_wat">>}),
    {ok, B} = all_rows(Db, {<<"sales">>, <<"from_wasm">>}),
    ?assertEqual(25, length(A)),
    ?assertEqual(A, B),
    %% the stored bytes are the canonical encoding
    {ok, Stored} = barrel_design_catalog:module_bytes(Db, WatD),
    ?assertEqual(WatD, crypto:hash(sha256, Stored)).

%% Rows of an encrypted database are encrypted in the derived store.
encrypted_rows(Config) ->
    Db = <<(?config(db, Config))/binary, "_enc">>,
    _ = barrel_docdb:delete_db(Db),
    application:set_env(barrel_docdb, test_encryption_master, <<"design secret">>),
    Sentinel = <<"sentinel-7d3f1a-customer-name">>,
    try
        {ok, _} = barrel_docdb:create_db(Db, #{encryption => #{provider => barrel_docdb_test_keyprovider}}),
        {ok, _} = barrel_design:install(Db, native_design(1), #{}),
        {ok, _} = barrel_docdb:put_doc(Db, invoice(<<"e">>, Sentinel, <<"open">>, <<"2026-12-01">>, [3])),
        {ok, _} = barrel_design:refresh(Db, ?V, #{timeout_ms => 5000}),
        {ok, [#{key := [Sentinel]}], _} = barrel_design:query(Db, ?V, #{group_level => 1}),
        Dir = barrel_design_store:db_dir(Db),
        ?assertEqual([], [F || F <- filelib:wildcard(filename:join(Dir, "**/*")),
                               filelib:is_regular(F),
                               {ok, Bin} <- [file:read_file(F)],
                               binary:match(Bin, Sentinel) =/= nomatch])
    after
        _ = barrel_design:uninstall(Db, <<"ar">>),
        _ = barrel_docdb:delete_db(Db),
        application:unset_env(barrel_docdb, test_encryption_master)
    end.

%%====================================================================
%% Helpers
%%====================================================================

update(Db, Id, Fields) ->
    {ok, Doc} = barrel_docdb:get_doc(Db, Id),
    {ok, _} = barrel_docdb:put_doc(Db, maps:merge(Doc, Fields)).

remote_version(Author) ->
    V = barrel_version:new(barrel_hlc:new_hlc(), Author),
    VV = barrel_vv:bump(barrel_vv:new(), V),
    {barrel_version:to_token(V), barrel_vv:encode(VV)}.

%% A caught-up view polls without writing; the next change is written
%% as one batch holding its rows and the state. An empty database's
%% first build still records that it completed.
idle_view_does_not_write(Config) ->
    Db = ?config(db, Config),
    seed(Db, 3),
    install_native(Db),
    ok = wait_caught_up(Db, ?V),
    {ok, #{views := #{?V := #{pid := P}}}} = barrel_design_dbs:lookup(Db),
    S = trace:session_create(idle_writes, self(), []),
    _ = trace:function(S, {barrel_design_store, write, 2}, true, [local]),
    _ = trace:process(S, P, true, [call, 'receive']),
    {Ticks, Idle} = idle_ticks(P, 5, 0, []),
    ?assert(Ticks >= 5),
    ?assertEqual([], Idle),
    {ok, _} = barrel_docdb:put_doc(Db, inv(101)),
    ok = wait_caught_up(Db, ?V),
    _ = trace:session_destroy(S),
    Writes = drain_writes(P, []),
    ?assertMatch([_], Writes),
    [Ops] = Writes,
    ?assert(lists:any(fun({put, <<"r", _/binary>>, _}) -> true; (_) -> false end, Ops)),
    ?assert(lists:any(fun({put, <<"s", _/binary>>, _}) -> true; (_) -> false end, Ops)),
    Empty = <<Db/binary, "_empty">>,
    _ = barrel_docdb:delete_db(Empty),
    {ok, _} = barrel_docdb:create_db(Empty),
    try
        {ok, _} = barrel_design:install(Empty, native_design(1), #{}),
        ok = barrel_design_test_util:wait_until(fun() ->
            case barrel_design:status(Empty, ?V) of
                {ok, #{status := complete}} -> true;
                _ -> false
            end
        end, 10000),
        {ok, #{store := Store}} = barrel_design_dbs:lookup(Empty),
        {ok, #{current := #{complete := true}}} = barrel_design_index:read_state(
            Store, barrel_design_index:view_id(<<"ar">>, <<"open">>))
    after
        _ = barrel_design:uninstall(Empty, <<"ar">>),
        _ = barrel_docdb:delete_db(Empty)
    end.

idle_ticks(_P, 0, N, Writes) -> {N, Writes};
idle_ticks(P, Left, N, Writes) ->
    receive
        {trace, P, 'receive', tick} -> idle_ticks(P, Left - 1, N + 1, Writes);
        {trace, P, call, {barrel_design_store, write, [_, Ops]}} ->
            idle_ticks(P, Left, N, [Ops | Writes]);
        {trace, P, _, _} -> idle_ticks(P, Left, N, Writes)
    after 10000 -> {N, Writes}
    end.

drain_writes(P, Acc) ->
    receive
        {trace, P, call, {barrel_design_store, write, [_, Ops]}} -> drain_writes(P, [Ops | Acc]);
        {trace, P, _, _} -> drain_writes(P, Acc)
    after 200 -> lists:reverse(Acc)
    end.
