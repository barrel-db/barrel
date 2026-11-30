-module(barrel_vectordb_scoped_search_tests).
-include_lib("eunit/include/eunit.hrl").

scoped_search_test_() ->
    [{atom_to_list(V) ++ "/" ++ atom_to_list(B), {timeout, 30, fun() -> exercise(V, B) end}}
     || {V, B} <- [{hnsw, memory}, {hnsw, disk}, {diskann, disk}]].

%% A scope that most documents pass is served from the unscoped ranking:
%% the filter runs on a few candidates, not on every stored document.
wide_scope_test_() ->
    [{atom_to_list(V) ++ "/" ++ atom_to_list(B), {timeout, 60, fun() -> wide_scope(V, B) end}}
     || {V, B} <- [{hnsw, memory}, {hnsw, disk}, {diskann, disk}]].

wide_scope(VectorBackend, Backend) ->
    Name = binary:encode_hex(crypto:strong_rand_bytes(12)),
    Dir = filename:join("/tmp", binary_to_list(Name)),
    Config = #{name => Name, path => Dir, dimension => 2,
               backend => VectorBackend, VectorBackend => #{distance_fn => euclidean},
               bm25_backend => Backend},
    {ok, Store} = barrel_vectordb:start_link(Config),
    try
        %% ten excluded documents rank first for both the vector and the
        %% words; the 190 others pass the filter
        Excluded = [{integer_to_binary(I), <<"needle needle needle">>, #{box => sent}, [1.0, 0.0]}
                    || I <- lists:seq(1, 10)],
        Eligible = [{integer_to_binary(I), <<"needle hay">>, #{box => inbox}, [1.0, I / 100]}
                    || I <- lists:seq(11, 200)],
        {ok, #{inserted := 200}} = barrel_vectordb:add_vector_batch(Store, Excluded ++ Eligible),
        Calls = counters:new(1, []),
        Filter = fun(#{box := Box}) -> counters:add(Calls, 1, 1), Box =:= inbox end,
        Opts = #{k => 5, filter => Filter},
        Inbox = [Id || {Id, _, _, _} <- Eligible],
        {ok, V} = barrel_vectordb:search_vector(Store, [1.0, 0.0], Opts),
        VIds = [Id || #{key := Id} <- V],
        ?assertEqual(5, length(lists:usort(VIds))),
        ?assertEqual([], VIds -- Inbox),
        ?assert(counters:get(Calls, 1) < 100),
        counters:put(Calls, 1, 0),
        {ok, L} = barrel_vectordb:search_bm25(Store, <<"needle">>, Opts),
        {ok, All} = barrel_vectordb:search_bm25(Store, <<"needle">>, #{k => 200}),
        ?assertEqual(lists:sublist([P || {Id, _} = P <- All, lists:member(Id, Inbox)], 5), L),
        ?assert(counters:get(Calls, 1) < 100)
    after
        ok = barrel_vectordb:stop(Store),
        file:del_dir_r(Dir)
    end.

%% DiskANN returns at most its search width (l_search, 100 by default), so
%% a scoped search widens that width too: eligible documents beyond the
%% 100 nearest are still found from the index, without a full scan.
diskann_widening_test_() ->
    {timeout, 120, fun diskann_widening/0}.

diskann_widening() ->
    Name = binary:encode_hex(crypto:strong_rand_bytes(12)),
    Dir = filename:join("/tmp", binary_to_list(Name)),
    Config = #{name => Name, path => Dir, dimension => 2, backend => diskann,
               diskann => #{distance_fn => euclidean}},
    {ok, Store} = barrel_vectordb:start_link(Config),
    try
        %% every 50th document passes: the fifth is about the 250th nearest
        Docs = [{integer_to_binary(I), <<"doc">>,
                 #{box => case I rem 50 of 0 -> inbox; _ -> sent end},
                 [1.0, I / 1000]} || I <- lists:seq(1, 2000)],
        {ok, #{inserted := 2000}} = barrel_vectordb:add_vector_batch(Store, Docs),
        Calls = counters:new(1, []),
        Filter = fun(#{box := Box}) -> counters:add(Calls, 1, 1), Box =:= inbox end,
        {ok, Hits} = barrel_vectordb:search_vector(Store, [1.0, 0.0], #{k => 5, filter => Filter}),
        Ids = [binary_to_integer(Id) || #{key := Id} <- Hits],
        ?assertEqual(5, length(lists:usort(Ids))),
        ?assert(lists:all(fun(I) -> I rem 50 =:= 0 end, Ids)),
        %% a full scan would run the filter on all 2000 documents
        ?assert(counters:get(Calls, 1) < 1000)
    after
        ok = barrel_vectordb:stop(Store),
        file:del_dir_r(Dir)
    end.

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
