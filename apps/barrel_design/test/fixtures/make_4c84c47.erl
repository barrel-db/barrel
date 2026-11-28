%% Writes the data of barrel_design at commit 4c84c47, for the upgrade
%% suite: the receivables Zig and native designs over 500 invoices,
%% indexed, plus `expected.config' with the manifests as installed and
%% what each view served. Run by make_4c84c47.sh against that commit;
%% it uses only the API of that release.
-module(make_4c84c47).
-export([run/1]).

-define(SELECT, <<"SELECT * FROM db WHERE type = 'invoice' AND status = 'open'">>).
-define(DB, <<"upgrade">>).

run([Out, Guest]) ->
    ok = application:load(barrel_docdb),
    ok = application:set_env(barrel_docdb, data_dir, filename:join(Out, "docdb")),
    ok = application:load(barrel_design),
    ok = application:set_env(barrel_design, data_dir, filename:join(Out, "design")),
    {ok, _} = application:ensure_all_started(barrel_design),
    {ok, _} = barrel_docdb:create_db(?DB),
    [{ok, _} = barrel_docdb:put_doc(?DB, invoice(I)) || I <- lists:seq(1, 500)],
    {ok, Wasm} = file:read_file(Guest),
    Digest = crypto:hash(sha256, Wasm),
    Designs = [wasm_design(Digest), native_design()],
    Installed = [begin
                     {ok, #{views := Vs}} = barrel_design:install(?DB, D, #{Digest => Wasm}),
                     {D, maps:map(fun(_, #{signature := S}) -> S end, Vs)}
                 end || D <- Designs],
    Views = [{Name, V} || {#{name := Name, views := Vs}, _} <- Installed, V <- maps:keys(Vs)],
    [{ok, _} = barrel_design:refresh(?DB, View, #{timeout_ms => 60000}) || View <- Views],
    Served = [{View, served(View)} || View <- Views],
    Expected = #{db => ?DB, module => Digest, installed => Installed, served => Served},
    ok = file:write_file(filename:join(Out, "expected.config"),
                         io_lib:format("~p.~n", [Expected])),
    ok = application:stop(barrel_design),
    ok = application:stop(barrel_docdb),
    halt(0).

served(View) ->
    {ok, #{generation := G}} = barrel_design:status(?DB, View),
    {ok, Groups, _} = barrel_design:query(?DB, View, #{group_level => 1, limit => 1000}),
    #{generation => G, rows => rows(View, #{reduce => false, limit => 100}, []),
      groups => Groups}.

rows(View, Opts, Acc) ->
    case barrel_design:query(?DB, View, Opts) of
        {ok, Rows, #{continuation := C}} -> rows(View, Opts#{continuation => C}, Acc ++ Rows);
        {ok, Rows, _} -> Acc ++ Rows
    end.

invoice(I) ->
    Customer = lists:nth(1 + I rem 7, [<<"Ada">>, <<"Bea">>, <<"Cy">>, <<"Dee">>, <<"Eve">>,
                                       <<"Fay">>, <<"Gus">>]),
    Status = case I rem 4 of 0 -> <<"paid">>; _ -> <<"open">> end,
    #{<<"id">> => iolist_to_binary(io_lib:format("inv-~4..0B", [I])),
      <<"type">> => <<"invoice">>, <<"customer">> => Customer, <<"status">> => Status,
      <<"due_on">> => iolist_to_binary(io_lib:format("2026-12-~2..0B", [1 + I rem 28])),
      <<"line_cents">> => [I * 10, -(I rem 9)]}.

wasm_design(Digest) ->
    Map = #{abi => 1, module => Digest, export => <<"map">>,
            fields => [{[<<"customer">>], text}, {[<<"due_on">>], text},
                       {[<<"line_cents">>], {array, i64}}]},
    View = #{select => ?SELECT, map => Map,
             key => [#{type => text, category => true, title => <<"Customer">>},
                     #{type => text, title => <<"Due">>}],
             value => #{type => i64}, reduce => '_sum'},
    #{name => <<"receivables">>, version => 2, views => #{<<"open_by_customer">> => View}}.

native_design() ->
    View = #{select => ?SELECT,
             key => [#{path => [<<"customer">>], type => text, category => true},
                     #{path => [<<"due_on">>], type => text}],
             value => #{sum => [<<"line_cents">>]}, reduce => '_count'},
    #{name => <<"receivables_native">>, version => 1,
      views => #{<<"open_by_customer">> => View}}.
