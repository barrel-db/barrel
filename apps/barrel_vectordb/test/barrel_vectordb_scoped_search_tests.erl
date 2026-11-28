-module(barrel_vectordb_scoped_search_tests).
-include_lib("eunit/include/eunit.hrl").

scoped_search_test_() ->
    [{atom_to_list(V) ++ "/" ++ atom_to_list(B), {timeout, 30, fun() -> exercise(V, B) end}}
     || {V, B} <- [{hnsw, memory}, {hnsw, disk}, {diskann, disk}]].

exercise(VectorBackend, Backend) ->
    Name = binary:encode_hex(crypto:strong_rand_bytes(12)),
    Dir = filename:join("/tmp", binary_to_list(Name)),
    Config = #{name => Name, path => Dir, dimension => 2,
               backend => VectorBackend, VectorBackend => #{distance_fn => euclidean},
               bm25_backend => Backend},
    try
        {ok, Store} = barrel_vectordb:start_link(Config),
        try
            Outside = [{integer_to_binary(I), <<"needle needle needle">>, #{box => sent}, [1.0, 0.0]}
                       || I <- lists:seq(1, 32)],
            Inside = [{<<"a">>, <<"needle first">>, #{box => inbox}, [1.0, 2.0]},
                      {<<"b">>, <<"needle second">>, #{box => inbox}, [1.0, 3.0]}],
            {ok, #{inserted := 34}} = barrel_vectordb:add_vector_batch(Store, Outside ++ Inside),
            check(Store),
            case Backend of
                disk ->
                    ok = barrel_vectordb_server:bm25_compact(Store),
                    check(Store);
                memory -> ok
            end
        after ok = barrel_vectordb:stop(Store) end,
        OpenConfig = case VectorBackend of
            diskann -> maps:remove(diskann, Config);
            hnsw -> Config
        end,
        {ok, ReadOnly} = barrel_vectordb:start_link(OpenConfig#{read_only => true}),
        try check(ReadOnly) after ok = barrel_vectordb:stop(ReadOnly) end
    after file:del_dir_r(Dir) end.

check(Store) ->
    Query = [1.0, 0.0],
    Opts = #{k => 3, filter => fun(#{box := Box}) -> Box =:= inbox end},
    {ok, V} = barrel_vectordb:search_vector(Store, Query, Opts),
    ?assertEqual([{<<"a">>, -1.0}, {<<"b">>, -2.0}],
                 [{Id, S} || #{key := Id, score := S} <- V]),
    {ok, L} = barrel_vectordb:search_bm25(Store, <<"needle">>, Opts),
    {ok, All} = barrel_vectordb:search_bm25(Store, <<"needle">>, #{k => 34}),
    ?assertEqual(lists:sort([P || {Id, _} = P <- All, Id =:= <<"a">> orelse Id =:= <<"b">>]),
                 lists:sort(L)),
    lists:foreach(fun(Fusion) ->
        Hybrid = Opts#{fusion => Fusion, query_vector => Query, include_metadata => false},
        {ok, H} = barrel_vectordb:search_hybrid(Store, <<"needle">>, Hybrid),
        ?assertEqual([<<"a">>, <<"b">>], lists:sort([Id || #{key := Id, text := _} <- H])),
        ?assert(lists:all(fun(Hit) -> not maps:is_key(metadata, Hit) end, H))
    end, [linear, rrf]),
    Bad = Opts#{filter => fun(_) -> error(bad_predicate) end, query_vector => Query},
    ?assertEqual({error, invalid_filter}, barrel_vectordb:search_hybrid(Store, <<"needle">>, Bad)).
