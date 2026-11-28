-module(barrel_design_dcbor_tests).
-include_lib("eunit/include/eunit.hrl").

-define(E(T), barrel_design_dcbor:encode(T)).

shortest_integers_test() ->
    ?assertEqual(<<16#17>>, ?E(23)),
    ?assertEqual(<<16#18, 24>>, ?E(24)),
    ?assertEqual(<<16#19, 1, 0>>, ?E(256)),
    ?assertEqual(<<16#20>>, ?E(-1)),
    ?assertEqual(<<16#1B, 255, 255, 255, 255, 255, 255, 255, 255>>, ?E(18446744073709551615)),
    ?assertEqual(<<16#3B, 255, 255, 255, 255, 255, 255, 255, 255>>, ?E(-18446744073709551616)).

out_of_range_refused_test() ->
    ?assertError({out_of_range, _}, ?E(18446744073709551616)),
    ?assertError({out_of_range, _}, ?E(-18446744073709551617)).

strings_test() ->
    ?assertEqual(<<16#63, "abc">>, ?E(<<"abc">>)),
    ?assertEqual(<<16#42, 0, 255>>, ?E({bytes, <<0, 255>>})),
    ?assertError({not_utf8, _}, ?E(<<255>>)).

%% keys sorted by their encoding: shorter first, then bytewise
map_order_test() ->
    ?assertEqual(<<16#A3, 16#61, "b", 1, 16#61, "z", 2, 16#62, "aa", 3>>,
                 ?E(#{<<"aa">> => 3, <<"z">> => 2, <<"b">> => 1})).

roundtrip_test() ->
    T = #{<<"k">> => [1, -2, null, true, false, <<"t">>, {bytes, <<1, 2>>}]},
    ?assertEqual({ok, #{<<"k">> => [1, -2, null, true, false, <<"t">>, <<1, 2>>]}},
                 barrel_design_dcbor:decode(?E(T))),
    ?assertEqual({error, invalid_cbor}, barrel_design_dcbor:decode(<<16#61>>)),
    ?assertEqual({error, invalid_cbor}, barrel_design_dcbor:decode(<<1, 2>>)).
