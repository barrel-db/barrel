-module(barrel_vectordb_diskann_ids_tests).
-include_lib("eunit/include/eunit.hrl").

%% A DiskANN store keeps its id mapping in its own directory and asks no
%% other process for a database, whatever process holds the default store
%% name `barrel_vectordb_store'.
own_id_db_test_() ->
    {timeout, 60, fun own_id_db/0}.

own_id_db() ->
    Self = self(),
    StandIn = spawn(fun Loop() -> receive M -> Self ! {stand_in, M}, Loop() end end),
    true = register(barrel_vectordb_store, StandIn),
    Dir = filename:join("/tmp", "diskann-ids-" ++
                        binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(8)))),
    Config = #{name => <<"own_ids">>, path => Dir, dimension => 2, backend => diskann},
    try
        {ok, Store} = barrel_vectordb:start_link(Config),
        Docs = [{integer_to_binary(I), <<"doc">>, #{}, [1.0, I / 10]} || I <- lists:seq(1, 20)],
        {ok, #{inserted := 20}} = barrel_vectordb:add_vector_batch(Store, Docs),
        ok = barrel_vectordb:stop(Store),
        {ok, Reopened} = barrel_vectordb:start_link(Config),
        try
            {ok, Hits} = barrel_vectordb:search_vector(Reopened, [1.0, 0.0], #{k => 3}),
            ?assertEqual(3, length(Hits))
        after
            ok = barrel_vectordb:stop(Reopened)
        end,
        ?assert(filelib:is_dir(filename:join([Dir, "diskann", "diskann_ids"]))),
        ?assertEqual(none, receive {stand_in, M} -> {got, M} after 0 -> none end)
    after
        unregister(barrel_vectordb_store),
        exit(StandIn, kill),
        file:del_dir_r(Dir)
    end.
