%% The Rust guests built from guests/rust (barrel-v1 crate): the
%% receivables map passes admission and emits the Zig guest's rows, on
%% the example's invoices and on 500 random ones, and the sum reducer
%% totals like `_sum'. Uses the committed fixtures, or the directory in
%% $BARREL_DESIGN_RUST_GUEST holding a fresh build.
-module(barrel_design_rust_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([admitted/1, rows_equal_zig_on_example/1, rows_equal_zig_on_random/1,
         reducer_equals_sum/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(barrel_design_test_util, [guest/1, invoice/5, wait_caught_up/2, all_rows/2]).

-define(SELECT, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>).
-define(FIELDS, [{[<<"customer">>], text}, {[<<"due_on">>], text},
                 {[<<"line_cents">>], {array, i64}}]).

all() ->
    [admitted, rows_equal_zig_on_example, rows_equal_zig_on_random, reducer_equals_sum].

init_per_suite(Config) ->
    ok = barrel_design_test_util:start(Config),
    Map = rust_guest("open_by_customer.wasm"),
    Reduce = rust_guest("sum_reduce.wasm"),
    Zig = guest("open_by_customer.wasm"),
    [{rust_map, Map}, {rust_reduce, Reduce}, {zig, Zig} | Config].

end_per_suite(_Config) ->
    barrel_design_test_util:stop().

init_per_testcase(Case, Config) ->
    Db = <<"rs_", (atom_to_binary(Case))/binary>>,
    _ = barrel_docdb:delete_db(Db),
    {ok, _} = barrel_docdb:create_db(Db),
    [{db, Db} | Config].

end_per_testcase(_Case, Config) ->
    Db = ?config(db, Config),
    _ = barrel_design:uninstall(Db, <<"rs">>),
    _ = barrel_docdb:delete_db(Db),
    ok.

%% A fresh build's directory, else the committed fixture.
rust_guest(Name) ->
    case os:getenv("BARREL_DESIGN_RUST_GUEST") of
        Dir when is_list(Dir), Dir =/= "" ->
            {ok, Bin} = file:read_file(filename:join(Dir, Name)),
            Bin;
        _ ->
            guest("rust_" ++ Name)
    end.

map_view(Digest) ->
    #{select => ?SELECT, map => #{module => Digest, fields => ?FIELDS},
      key => [#{type => text, category => true}, #{type => text}],
      value => #{type => i64}, reduce => '_sum'}.

install_both(Config) ->
    Rust = ?config(rust_map, Config),
    Zig = ?config(zig, Config),
    R = crypto:hash(sha256, Rust),
    Z = crypto:hash(sha256, Zig),
    Db = ?config(db, Config),
    {ok, _} = barrel_design:install(Db, barrel_design_test_util:design(<<"rs">>, 1, #{
        <<"rust">> => map_view(R), <<"zig">> => map_view(Z)}), #{R => Rust, Z => Zig}),
    ok = wait_caught_up(Db, {<<"rs">>, <<"rust">>}),
    ok = wait_caught_up(Db, {<<"rs">>, <<"zig">>}).

%%====================================================================
%% Cases
%%====================================================================

admitted(Config) ->
    [begin
         D = crypto:hash(sha256, Bin),
         {ok, _} = barrel_design_module:check_bytes(Bin, D, #{export => Export, role => Role,
                                                              max_memory_pages => 1})
     end || {Bin, Export, Role} <- [{?config(rust_map, Config), <<"map">>, map},
                                    {?config(rust_reduce, Config), <<"reduce">>, reduce}]].

%% The example's invoices (docs/architecture/examples/receivables).
rows_equal_zig_on_example(Config) ->
    Db = ?config(db, Config),
    [{ok, _} = barrel_docdb:put_doc(Db, invoice(Id, C, St, Due, L))
     || {Id, C, St, Due, L} <- [{<<"inv-101">>, <<"Ada">>, <<"open">>, <<"2026-12-15">>, [1000, -250]},
                                {<<"inv-099">>, <<"Ada">>, <<"paid">>, <<"2026-12-02">>, [9900]},
                                {<<"inv-200">>, <<"Bea">>, <<"open">>, <<"2026-12-03">>, [900]},
                                {<<"inv-102">>, <<"Ada">>, <<"open">>, <<"2026-12-01">>,
                                 [1250, 750, -200]}]],
    ok = install_both(Config),
    {ok, Rust} = all_rows(Db, {<<"rs">>, <<"rust">>}),
    ?assertEqual({ok, Rust}, all_rows(Db, {<<"rs">>, <<"zig">>})),
    ?assertEqual(3, length(Rust)).

rows_equal_zig_on_random(Config) ->
    Db = ?config(db, Config),
    _ = rand:seed(exsss, {3, 5, 8}),
    Docs = [random_invoice(I) || I <- lists:seq(1, 500)],
    [{ok, _} | _] = barrel_docdb:put_docs(Db, Docs),
    ok = install_both(Config),
    {ok, Rust} = all_rows(Db, {<<"rs">>, <<"rust">>}),
    ?assertEqual({ok, Rust}, all_rows(Db, {<<"rs">>, <<"zig">>})),
    ?assert(length(Rust) > 100).

%% Missing fields, wrong types, empty and long line lists, and large and
%% negative amounts.
random_invoice(I) ->
    Customer = case rand:uniform(10) of
        1 -> 42;
        _ -> lists:nth(rand:uniform(5), [<<"Ada">>, <<"Bea">>, <<"Cy">>, <<"Dée"/utf8>>, <<"Eve">>])
    end,
    Lines = [case rand:uniform(20) of
                 1 -> rand:uniform(1 bsl 40);
                 2 -> -rand:uniform(1 bsl 30);
                 _ -> rand:uniform(100000) - 50000
             end || _ <- lists:seq(1, rand:uniform(70) - 1)],
    Base = invoice(integer_to_binary(I), Customer,
                   lists:nth(rand:uniform(3), [<<"open">>, <<"open">>, <<"paid">>]),
                   iolist_to_binary(io_lib:format("2026-12-~2..0B", [rand:uniform(28)])), Lines),
    case rand:uniform(15) of
        1 -> maps:remove(<<"due_on">>, Base);
        _ -> Base
    end.

reducer_equals_sum(Config) ->
    Db = ?config(db, Config),
    Reduce = ?config(rust_reduce, Config),
    R = crypto:hash(sha256, Reduce),
    [{ok, _} | _] = barrel_docdb:put_docs(Db, [#{<<"id">> => integer_to_binary(I),
                                                 <<"type">> => <<"sale">>,
                                                 <<"customer">> => lists:nth(1 + I rem 3, [<<"Ada">>, <<"Bea">>, <<"Cy">>]),
                                                 <<"cents">> => I * 7 - 900}
                                               || I <- lists:seq(1, 600)]),
    Native = #{select => <<"SELECT * FROM db WHERE type = 'sale'">>,
               key => #{path => [<<"customer">>], type => text},
               value => #{path => [<<"cents">>], type => i64}},
    {ok, _} = barrel_design:install(Db, barrel_design_test_util:design(<<"rs">>, 1, #{
        <<"wasm">> => Native#{reduce => #{module => R, value => #{type => i64}}},
        <<"sum">> => Native#{reduce => '_sum'}}), #{R => Reduce}),
    ok = wait_caught_up(Db, {<<"rs">>, <<"wasm">>}),
    ok = wait_caught_up(Db, {<<"rs">>, <<"sum">>}),
    Q = fun(V) -> barrel_design:query(Db, {<<"rs">>, V}, #{group_level => exact}) end,
    {ok, Groups, _} = Q(<<"wasm">>),
    {ok, Groups, _} = Q(<<"sum">>),
    ?assertEqual(3, length(Groups)).
