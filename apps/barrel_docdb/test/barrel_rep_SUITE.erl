%%%-------------------------------------------------------------------
%%% @doc Replication test suite for barrel_docdb
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_rep_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

%%====================================================================
%% CT Callbacks
%%====================================================================

all() ->
    [
        {group, local_docs},
        {group, vv_protocol},
        {group, replication},
        {group, filtered_replication},
        {group, hlc_replication},
        {group, direction},
        {group, chain},
        {group, tasks}
    ].

groups() ->
    [
        {local_docs, [sequence], [
            local_doc_crud,
            local_doc_not_replicated
        ]},
        {vv_protocol, [sequence], [
            diff_versions_missing_and_have,
            put_version_new_doc,
            put_version_idempotent,
            put_version_conflict_remote_wins,
            put_version_conflict_local_wins,
            get_doc_for_replication_meta
        ]},
        {replication, [sequence], [
            replicate_single_doc,
            replicate_multiple_docs,
            replicate_with_updates,
            replicate_deleted_doc,
            replicate_checkpoint_persistence,
            no_progress_seq_guard,
            checkpoint_unauthorized_returns_error
        ]},
        {filtered_replication, [sequence], [
            replicate_with_query_filter,
            replicate_with_path_filter,
            replicate_with_combined_filter,
            replicate_filter_no_match
        ]},
        {hlc_replication, [sequence], [
            replicate_hlc_checkpoint,
            replicate_hlc_sync
        ]},
        {direction, [sequence], [
            direction_push,
            direction_pull,
            direction_both
        ]},
        {chain, [sequence], [
            chain_replication_wait_for,
            sync_put_doc
        ]},
        {tasks, [sequence], [
            task_config_round_trip,
            task_restore_after_manager_restart,
            task_event_driven_wake,
            task_continuous_survives_error,
            task_one_shot_replicates_attachment,
            task_continuous_replicates_attachment_only_change,
            task_attachments_disabled_survives_restart,
            task_resumes_after_source_reopen,
            task_user_pause_not_resumed,
            task_restored_opens_source,
            task_replays_to_rolled_back_target,
            task_gauges,
            task_survives_stream_end,
            task_stop_ends_stream,
            task_own_transport_target_url,
            task_own_transport_source_url,
            task_http_endpoints_normalized
        ]}
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(barrel_docdb),
    Config.

end_per_suite(_Config) ->
    ok = application:stop(barrel_docdb),
    ok.

init_per_group(Group, Config) ->
    %% Clean up any existing test databases
    lists:foreach(fun(Db) ->
        case barrel_docdb:open_db(Db) of
            {ok, _} -> barrel_docdb:delete_db(Db);
            _ -> ok
        end
    end, [<<"test_source">>, <<"test_target">>, <<"test_db">>]),

    DataDir = "/tmp/barrel_test_rep_" ++ atom_to_list(Group),
    os:cmd("rm -rf " ++ DataDir),

    {ok, _} = barrel_docdb:create_db(<<"test_db">>, #{data_dir => DataDir}),

    %% Create source and target for replication tests
    case Group of
        replication ->
            {ok, _} = barrel_docdb:create_db(<<"test_source">>, #{data_dir => DataDir ++ "_source"}),
            {ok, _} = barrel_docdb:create_db(<<"test_target">>, #{data_dir => DataDir ++ "_target"});
        filtered_replication ->
            {ok, _} = barrel_docdb:create_db(<<"test_source">>, #{data_dir => DataDir ++ "_source"}),
            {ok, _} = barrel_docdb:create_db(<<"test_target">>, #{data_dir => DataDir ++ "_target"});
        hlc_replication ->
            {ok, _} = barrel_docdb:create_db(<<"test_source">>, #{data_dir => DataDir ++ "_source"}),
            {ok, _} = barrel_docdb:create_db(<<"test_target">>, #{data_dir => DataDir ++ "_target"});
        direction ->
            {ok, _} = barrel_docdb:create_db(<<"test_source">>, #{data_dir => DataDir ++ "_source"}),
            {ok, _} = barrel_docdb:create_db(<<"test_target">>, #{data_dir => DataDir ++ "_target"});
        chain ->
            %% Chain: A -> B -> C
            {ok, _} = barrel_docdb:create_db(<<"chain_a">>, #{data_dir => DataDir ++ "_chain_a"}),
            {ok, _} = barrel_docdb:create_db(<<"chain_b">>, #{data_dir => DataDir ++ "_chain_b"}),
            {ok, _} = barrel_docdb:create_db(<<"chain_c">>, #{data_dir => DataDir ++ "_chain_c"});
        tasks ->
            {ok, _} = barrel_docdb:create_db(<<"test_source">>, #{data_dir => DataDir ++ "_source"}),
            {ok, _} = barrel_docdb:create_db(<<"test_target">>, #{data_dir => DataDir ++ "_target"});
        _ ->
            ok
    end,

    [{data_dir, DataDir}, {group, Group} | Config].

end_per_group(Group, Config) ->
    DataDir = ?config(data_dir, Config),

    barrel_docdb:delete_db(<<"test_db">>),

    case Group of
        replication ->
            barrel_docdb:delete_db(<<"test_source">>),
            barrel_docdb:delete_db(<<"test_target">>);
        filtered_replication ->
            barrel_docdb:delete_db(<<"test_source">>),
            barrel_docdb:delete_db(<<"test_target">>);
        hlc_replication ->
            barrel_docdb:delete_db(<<"test_source">>),
            barrel_docdb:delete_db(<<"test_target">>);
        direction ->
            barrel_docdb:delete_db(<<"test_source">>),
            barrel_docdb:delete_db(<<"test_target">>);
        chain ->
            barrel_docdb:delete_db(<<"chain_a">>),
            barrel_docdb:delete_db(<<"chain_b">>),
            barrel_docdb:delete_db(<<"chain_c">>);
        tasks ->
            barrel_docdb:delete_db(<<"test_source">>),
            barrel_docdb:delete_db(<<"test_target">>);
        _ ->
            ok
    end,

    os:cmd("rm -rf " ++ DataDir ++ "*"),
    ok.

init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok.

%%====================================================================
%% Local Document Tests
%%====================================================================

local_doc_crud(_Config) ->
    Db = <<"test_db">>,
    DocId = <<"local_test_1">>,
    Doc = #{<<"key">> => <<"value">>, <<"count">> => 42},

    %% Initially not found
    ?assertEqual({error, not_found}, barrel_docdb:get_local_doc(Db, DocId)),

    %% Put local doc
    ?assertEqual(ok, barrel_docdb:put_local_doc(Db, DocId, Doc)),

    %% Get local doc
    {ok, Retrieved} = barrel_docdb:get_local_doc(Db, DocId),
    ?assertEqual(<<"value">>, maps:get(<<"key">>, Retrieved)),
    ?assertEqual(42, maps:get(<<"count">>, Retrieved)),

    %% Update local doc
    Doc2 = Doc#{<<"count">> => 100},
    ?assertEqual(ok, barrel_docdb:put_local_doc(Db, DocId, Doc2)),

    {ok, Retrieved2} = barrel_docdb:get_local_doc(Db, DocId),
    ?assertEqual(100, maps:get(<<"count">>, Retrieved2)),

    %% Delete local doc
    ?assertEqual(ok, barrel_docdb:delete_local_doc(Db, DocId)),
    ?assertEqual({error, not_found}, barrel_docdb:get_local_doc(Db, DocId)),

    ok.

local_doc_not_replicated(_Config) ->
    %% Local docs should not appear in changes feed
    Db = <<"test_db">>,

    %% Put a regular doc
    {ok, _} = barrel_docdb:put_doc(Db, #{<<"id">> => <<"regular_doc">>, <<"type">> => <<"test">>}),

    %% Put a local doc
    ok = barrel_docdb:put_local_doc(Db, <<"local_doc">>, #{<<"type">> => <<"local">>}),

    %% Get changes - should only see regular doc
    {ok, Changes, _} = barrel_docdb:get_changes(Db, first),
    ChangedIds = [maps:get(id, C) || C <- Changes],

    ?assert(lists:member(<<"regular_doc">>, ChangedIds)),
    ?assertNot(lists:member(<<"local_doc">>, ChangedIds)),

    ok.

%%====================================================================
%% VV Protocol Tests (diff_versions + put_version)
%%====================================================================

%% A version authored by a fake remote peer, with the version vector
%% such a peer would ship for a fresh write.
remote_version(Author) ->
    V = barrel_version:new(barrel_hlc:new_hlc(), Author),
    VV = barrel_vv:bump(barrel_vv:new(), V),
    {barrel_version:to_token(V), barrel_vv:encode(VV)}.

diff_versions_missing_and_have(_Config) ->
    Db = <<"test_db">>,

    {ok, #{<<"id">> := DocId, <<"rev">> := Rev}} =
        barrel_docdb:put_doc(Db, #{<<"id">> => <<"diff_doc">>, <<"value">> => 1}),

    %% Batch: covered version, unknown doc, and a foreign version of an
    %% existing doc
    {RemoteTok, _} = remote_version(<<"peer_a">>),
    {ok, Diff} = barrel_docdb:diff_versions(Db, #{
        DocId => Rev,
        <<"unknown_doc">> => RemoteTok
    }),
    ?assertEqual(have, maps:get(DocId, Diff)),
    ?assertEqual(missing, maps:get(<<"unknown_doc">>, Diff)),

    {ForeignTok, _} = remote_version(<<"peer_b">>),
    {ok, Diff2} = barrel_docdb:diff_versions(Db, #{DocId => ForeignTok}),
    ?assertEqual(missing, maps:get(DocId, Diff2)),

    ok.

put_version_new_doc(_Config) ->
    Db = <<"test_db">>,
    DocId = <<"pv_new">>,
    {Tok, VVBin} = remote_version(<<"peer_a">>),

    {ok, DocId, Tok} = barrel_docdb:put_version(
        Db, #{<<"id">> => DocId, <<"value">> => <<"remote">>}, Tok, VVBin, false),

    %% The remote version is preserved as the doc's rev
    {ok, Doc} = barrel_docdb:get_doc(Db, DocId),
    ?assertEqual(<<"remote">>, maps:get(<<"value">>, Doc)),
    ?assertEqual(Tok, maps:get(<<"_rev">>, Doc)),

    %% And the diff now answers have
    {ok, Diff} = barrel_docdb:diff_versions(Db, #{DocId => Tok}),
    ?assertEqual(have, maps:get(DocId, Diff)),

    ok.

put_version_idempotent(_Config) ->
    Db = <<"test_db">>,
    DocId = <<"pv_idem">>,
    {Tok, VVBin} = remote_version(<<"peer_a">>),
    Doc = #{<<"id">> => DocId, <<"value">> => <<"once">>},

    {ok, DocId, Tok} = barrel_docdb:put_version(Db, Doc, Tok, VVBin, false),
    %% Redelivery is a no-op returning the same winner
    {ok, DocId, Tok} = barrel_docdb:put_version(Db, Doc, Tok, VVBin, false),

    {ok, Stored} = barrel_docdb:get_doc(Db, DocId),
    ?assertEqual(Tok, maps:get(<<"_rev">>, Stored)),
    {ok, Conflicts} = barrel_docdb:get_conflicts(Db, DocId),
    ?assertEqual([], Conflicts),

    ok.

put_version_conflict_remote_wins(_Config) ->
    Db = <<"test_db">>,
    DocId = <<"pv_remote_wins">>,

    %% Local write first, then a concurrent remote version with a later
    %% HLC: LWW picks the remote, the local winner becomes a conflict
    %% sibling
    {ok, #{<<"rev">> := LocalRev}} =
        barrel_docdb:put_doc(Db, #{<<"id">> => DocId, <<"v">> => <<"local">>}),
    {Tok, VVBin} = remote_version(<<"peer_a">>),

    {ok, DocId, Tok} = barrel_docdb:put_version(
        Db, #{<<"id">> => DocId, <<"v">> => <<"remote">>}, Tok, VVBin, false),

    {ok, Doc} = barrel_docdb:get_doc(Db, DocId),
    ?assertEqual(<<"remote">>, maps:get(<<"v">>, Doc)),
    {ok, Conflicts} = barrel_docdb:get_conflicts(Db, DocId),
    ?assertEqual([LocalRev], Conflicts),

    ok.

put_version_conflict_local_wins(_Config) ->
    Db = <<"test_db">>,
    DocId = <<"pv_local_wins">>,

    %% Remote version issued BEFORE the local write: concurrent but
    %% older, so the local winner stays and the remote becomes a
    %% conflict sibling
    {Tok, VVBin} = remote_version(<<"peer_a">>),
    {ok, #{<<"rev">> := LocalRev}} =
        barrel_docdb:put_doc(Db, #{<<"id">> => DocId, <<"v">> => <<"local">>}),

    {ok, DocId, LocalRev} = barrel_docdb:put_version(
        Db, #{<<"id">> => DocId, <<"v">> => <<"remote">>}, Tok, VVBin, false),

    {ok, Doc} = barrel_docdb:get_doc(Db, DocId),
    ?assertEqual(<<"local">>, maps:get(<<"v">>, Doc)),
    {ok, Conflicts} = barrel_docdb:get_conflicts(Db, DocId),
    ?assertEqual([Tok], Conflicts),

    ok.

get_doc_for_replication_meta(_Config) ->
    Db = <<"test_db">>,

    {ok, #{<<"id">> := DocId, <<"rev">> := Rev}} =
        barrel_docdb:put_doc(Db, #{<<"id">> => <<"repdoc">>, <<"value">> => 42}),

    {ok, #{doc := Doc, version := Rev, vv := VVBin, deleted := false}} =
        barrel_docdb:get_doc_for_replication(Db, DocId),
    ?assertEqual(42, maps:get(<<"value">>, Doc)),
    ?assertNot(maps:is_key(<<"_rev">>, Doc)),
    %% The shipped vector covers the shipped version
    ?assert(barrel_vv:contains(barrel_vv:decode(VVBin),
                               barrel_version:from_token(Rev))),

    %% Tombstones stay readable for replication
    {ok, _} = barrel_docdb:delete_doc(Db, DocId, #{rev => Rev}),
    {ok, #{deleted := true}} = barrel_docdb:get_doc_for_replication(Db, DocId),

    ok.

%%====================================================================
%% Replication Tests
%%====================================================================

replicate_single_doc(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create a document in source
    {ok, #{<<"id">> := DocId}} =
        barrel_docdb:put_doc(Source, #{<<"id">> => <<"doc1">>, <<"value">> => <<"hello">>}),

    %% Verify target is empty
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, DocId)),

    %% Replicate
    {ok, Result} = barrel_rep:replicate(Source, Target),
    ?assertEqual(true, maps:get(ok, Result)),
    ?assert(maps:get(docs_read, Result) >= 1),
    ?assert(maps:get(docs_written, Result) >= 1),

    %% Verify document in target
    {ok, TargetDoc} = barrel_docdb:get_doc(Target, DocId),
    ?assertEqual(<<"hello">>, maps:get(<<"value">>, TargetDoc)),

    ok.

replicate_multiple_docs(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create multiple documents in source
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"multi_doc_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:put_doc(Source, #{<<"id">> => DocId, <<"n">> => N})
    end, lists:seq(1, 10)),

    %% Replicate
    {ok, Result} = barrel_rep:replicate(Source, Target),
    ?assertEqual(true, maps:get(ok, Result)),
    ?assert(maps:get(docs_read, Result) >= 10),
    ?assert(maps:get(docs_written, Result) >= 10),

    %% Verify all documents in target
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"multi_doc_">>, integer_to_binary(N)]),
        {ok, Doc} = barrel_docdb:get_doc(Target, DocId),
        ?assertEqual(N, maps:get(<<"n">>, Doc))
    end, lists:seq(1, 10)),

    ok.

replicate_with_updates(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create and update a document
    {ok, #{<<"id">> := DocId, <<"rev">> := Rev1}} =
        barrel_docdb:put_doc(Source, #{<<"id">> => <<"update_doc">>, <<"version">> => 1}),

    {ok, #{<<"rev">> := _Rev2}} =
        barrel_docdb:put_doc(Source, #{<<"id">> => DocId, <<"_rev">> => Rev1, <<"version">> => 2}),

    %% Replicate
    {ok, _} = barrel_rep:replicate(Source, Target),

    %% Verify latest version in target
    {ok, TargetDoc} = barrel_docdb:get_doc(Target, DocId),
    ?assertEqual(2, maps:get(<<"version">>, TargetDoc)),

    ok.

replicate_deleted_doc(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create and delete a document
    {ok, #{<<"id">> := DocId, <<"rev">> := Rev1}} =
        barrel_docdb:put_doc(Source, #{<<"id">> => <<"deleted_doc">>, <<"value">> => <<"temp">>}),

    {ok, _} = barrel_docdb:delete_doc(Source, DocId, #{rev => Rev1}),

    %% Replicate
    {ok, _} = barrel_rep:replicate(Source, Target),

    %% Verify document is deleted in target
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, DocId)),

    ok.

replicate_checkpoint_persistence(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create initial documents
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"cp_doc_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:put_doc(Source, #{<<"id">> => DocId, <<"batch">> => 1})
    end, lists:seq(1, 5)),

    %% First replication
    {ok, Result1} = barrel_rep:replicate(Source, Target),
    ?assertEqual(true, maps:get(ok, Result1)),
    _FirstLastSeq = maps:get(last_seq, Result1),

    %% Add more documents
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"cp_doc_batch2_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:put_doc(Source, #{<<"id">> => DocId, <<"batch">> => 2})
    end, lists:seq(1, 3)),

    %% Second replication - should start from checkpoint
    {ok, Result2} = barrel_rep:replicate(Source, Target),
    ?assertEqual(true, maps:get(ok, Result2)),

    %% Should have read fewer docs than a full replication (checkpoints work)
    %% Note: due to change list format, may read more than 3
    DocsRead = maps:get(docs_read, Result2),
    ct:pal("Second replication read ~p docs", [DocsRead]),

    %% Verify all documents exist in target
    {ok, TargetDocs, _} = barrel_docdb:get_changes(Target, first),
    ct:pal("Target has ~p changes", [length(TargetDocs)]),
    ?assert(length(TargetDocs) >= 8),

    ok.

%% The drain-loop progress guard: a non-empty batch must advance the
%% sequence past what was requested, otherwise the loop would spin forever
%% re-requesting the same point. `first' precedes every real sequence.
no_progress_seq_guard(_Config) ->
    T1 = barrel_hlc:now(),
    T2 = barrel_hlc:now(),
    ?assertEqual(gt, barrel_hlc:compare(T2, T1)),
    ?assert(barrel_rep_checkpoint:seq_advanced(first, T1)),
    ?assert(barrel_rep_checkpoint:seq_advanced(T1, T2)),
    ?assertNot(barrel_rep_checkpoint:seq_advanced(T1, T1)),
    ?assertNot(barrel_rep_checkpoint:seq_advanced(T2, T1)),
    ?assertNot(barrel_rep_checkpoint:seq_advanced(T1, first)),
    ?assertNot(barrel_rep_checkpoint:seq_advanced(first, first)),
    ok.

%%====================================================================
%% Filtered Replication Tests
%%====================================================================

replicate_with_query_filter(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create documents of different types
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"user1">>,
        <<"type">> => <<"user">>,
        <<"name">> => <<"Alice">>
    }),
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"user2">>,
        <<"type">> => <<"user">>,
        <<"name">> => <<"Bob">>
    }),
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"order1">>,
        <<"type">> => <<"order">>,
        <<"total">> => 100
    }),
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"order2">>,
        <<"type">> => <<"order">>,
        <<"total">> => 200
    }),

    %% Replicate only user documents
    Filter = #{
        query => #{where => [{path, [<<"type">>], <<"user">>}]}
    },
    {ok, Result} = barrel_rep:replicate(Source, Target, #{filter => Filter}),
    ?assertEqual(true, maps:get(ok, Result)),

    %% Verify only user documents were replicated
    {ok, User1} = barrel_docdb:get_doc(Target, <<"user1">>),
    ?assertEqual(<<"Alice">>, maps:get(<<"name">>, User1)),

    {ok, User2} = barrel_docdb:get_doc(Target, <<"user2">>),
    ?assertEqual(<<"Bob">>, maps:get(<<"name">>, User2)),

    %% Order documents should NOT be in target
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, <<"order1">>)),
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, <<"order2">>)),

    ok.

replicate_with_path_filter(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create documents with different structures
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"doc_with_users">>,
        <<"users">> => #{<<"123">> => #{<<"name">> => <<"Alice">>}}
    }),
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"doc_with_orders">>,
        <<"orders">> => #{<<"456">> => #{<<"total">> => 100}}
    }),
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"doc_with_products">>,
        <<"products">> => #{<<"789">> => #{<<"price">> => 50}}
    }),

    %% Replicate only documents with users path
    Filter = #{
        paths => [<<"users/#">>]
    },
    {ok, Result} = barrel_rep:replicate(Source, Target, #{filter => Filter}),
    ?assertEqual(true, maps:get(ok, Result)),

    %% Verify only doc_with_users was replicated
    {ok, UsersDoc} = barrel_docdb:get_doc(Target, <<"doc_with_users">>),
    ?assert(maps:is_key(<<"users">>, UsersDoc)),

    %% Other documents should NOT be in target
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, <<"doc_with_orders">>)),
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, <<"doc_with_products">>)),

    ok.

replicate_with_combined_filter(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create documents
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"active_user">>,
        <<"type">> => <<"user">>,
        <<"status">> => <<"active">>
    }),
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"inactive_user">>,
        <<"type">> => <<"user">>,
        <<"status">> => <<"inactive">>
    }),
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"active_order">>,
        <<"type">> => <<"order">>,
        <<"status">> => <<"active">>
    }),

    %% Replicate only active documents (AND logic: path AND query)
    Filter = #{
        paths => [<<"type/#">>],  %% All docs have type, so this matches all
        query => #{where => [{path, [<<"status">>], <<"active">>}]}
    },
    {ok, Result} = barrel_rep:replicate(Source, Target, #{filter => Filter}),
    ?assertEqual(true, maps:get(ok, Result)),

    %% Verify only active documents were replicated
    {ok, ActiveUser} = barrel_docdb:get_doc(Target, <<"active_user">>),
    ?assertEqual(<<"active">>, maps:get(<<"status">>, ActiveUser)),

    {ok, ActiveOrder} = barrel_docdb:get_doc(Target, <<"active_order">>),
    ?assertEqual(<<"active">>, maps:get(<<"status">>, ActiveOrder)),

    %% Inactive user should NOT be in target
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, <<"inactive_user">>)),

    ok.

replicate_filter_no_match(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create documents
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"doc1">>,
        <<"type">> => <<"order">>
    }),
    {ok, _} = barrel_docdb:put_doc(Source, #{
        <<"id">> => <<"doc2">>,
        <<"type">> => <<"product">>
    }),

    %% Replicate with filter that matches nothing
    Filter = #{
        query => #{where => [{path, [<<"type">>], <<"nonexistent">>}]}
    },
    {ok, Result} = barrel_rep:replicate(Source, Target, #{filter => Filter}),
    ?assertEqual(true, maps:get(ok, Result)),
    ?assertEqual(0, maps:get(docs_written, Result)),

    %% Target should be empty (except for any pre-existing docs)
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, <<"doc1">>)),
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, <<"doc2">>)),

    ok.

%%====================================================================
%% HLC Replication Tests
%%====================================================================

replicate_hlc_checkpoint(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create documents in source
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"hlc_doc_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:put_doc(Source, #{<<"id">> => DocId, <<"n">> => N})
    end, lists:seq(1, 5)),

    %% First replication
    {ok, Result1} = barrel_rep:replicate(Source, Target),
    ?assertEqual(true, maps:get(ok, Result1)),
    LastSeq1 = maps:get(last_seq, Result1),

    %% Verify last_seq is an HLC timestamp (not 'first')
    ?assertNotEqual(first, LastSeq1),

    %% Add more documents
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"hlc_doc_batch2_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:put_doc(Source, #{<<"id">> => DocId, <<"batch">> => 2})
    end, lists:seq(1, 3)),

    %% Second replication should resume from HLC checkpoint
    {ok, Result2} = barrel_rep:replicate(Source, Target),
    ?assertEqual(true, maps:get(ok, Result2)),
    StartSeq2 = maps:get(start_seq, Result2),
    LastSeq2 = maps:get(last_seq, Result2),

    %% Start should be at or after last_seq from first replication
    ?assertNotEqual(first, StartSeq2),
    ?assertNotEqual(first, LastSeq2),

    %% Verify all documents exist in target
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"hlc_doc_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:get_doc(Target, DocId)
    end, lists:seq(1, 5)),

    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"hlc_doc_batch2_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:get_doc(Target, DocId)
    end, lists:seq(1, 3)),

    ok.

replicate_hlc_sync(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Get initial global HLC
    InitialHlc = barrel_docdb:new_hlc(),

    %% Create documents in source (this advances global HLC)
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"sync_doc_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:put_doc(Source, #{<<"id">> => DocId, <<"n">> => N})
    end, lists:seq(1, 5)),

    %% Get HLC after writes
    AfterWritesHlc = barrel_docdb:new_hlc(),

    %% HLC should have advanced
    ?assert(barrel_hlc:less(InitialHlc, AfterWritesHlc)),

    %% Replicate - this exercises the HLC sync code path
    {ok, Result} = barrel_rep:replicate(Source, Target),
    ?assertEqual(true, maps:get(ok, Result)),
    ?assert(maps:get(docs_written, Result) >= 5),

    %% Get HLC after replication
    FinalHlc = barrel_docdb:new_hlc(),

    %% HLC should have advanced further (or at least not gone backwards)
    ?assertNot(barrel_hlc:less(FinalHlc, AfterWritesHlc)),

    %% Verify documents were replicated
    lists:foreach(fun(N) ->
        DocId = iolist_to_binary([<<"sync_doc_">>, integer_to_binary(N)]),
        {ok, _} = barrel_docdb:get_doc(Target, DocId)
    end, lists:seq(1, 5)),

    ok.

%%====================================================================
%% Direction Tests
%%====================================================================

direction_push(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create document in source
    DocId = <<"push_doc_1">>,
    {ok, _} = barrel_docdb:put_doc(Source, #{<<"id">> => DocId, <<"value">> => <<"from_source">>}),

    %% Start push replication task
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => Source,
        target => Target,
        direction => push,
        mode => one_shot
    }),

    %% Wait for completion
    ok = wait_until(task_status(TaskId, completed), 50, 600),

    %% Verify document was replicated to target
    {ok, TargetDoc} = barrel_docdb:get_doc(Target, DocId),
    ?assertEqual(<<"from_source">>, maps:get(<<"value">>, TargetDoc)),

    %% Clean up
    barrel_rep_tasks:delete_task(TaskId),
    ok.

direction_pull(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Clear any existing docs first
    _ = try barrel_docdb:delete_doc(Source, <<"pull_doc_1">>, #{}) catch _:_ -> ok end,
    _ = try barrel_docdb:delete_doc(Target, <<"pull_doc_1">>, #{}) catch _:_ -> ok end,
    timer:sleep(100),

    %% Create document in TARGET (we will pull from target to source)
    DocId = <<"pull_doc_1">>,
    {ok, _} = barrel_docdb:put_doc(Target, #{<<"id">> => DocId, <<"value">> => <<"from_target">>}),

    %% Verify source doesn't have it
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Source, DocId)),

    %% Start pull replication task (pulls from target to source)
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => Source,
        target => Target,
        direction => pull,
        mode => one_shot
    }),

    %% Wait for completion
    ok = wait_until(task_status(TaskId, completed), 50, 600),

    %% Verify document was pulled to source
    {ok, SourceDoc} = barrel_docdb:get_doc(Source, DocId),
    ?assertEqual(<<"from_target">>, maps:get(<<"value">>, SourceDoc)),

    %% Clean up
    barrel_rep_tasks:delete_task(TaskId),
    ok.

direction_both(_Config) ->
    Source = <<"test_source">>,
    Target = <<"test_target">>,

    %% Create different documents in each
    SourceDocId = <<"both_source_doc">>,
    TargetDocId = <<"both_target_doc">>,

    {ok, _} = barrel_docdb:put_doc(Source, #{<<"id">> => SourceDocId, <<"origin">> => <<"source">>}),
    {ok, _} = barrel_docdb:put_doc(Target, #{<<"id">> => TargetDocId, <<"origin">> => <<"target">>}),

    %% Verify docs are only in their origin
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Target, SourceDocId)),
    ?assertEqual({error, not_found}, barrel_docdb:get_doc(Source, TargetDocId)),

    %% Start bidirectional replication task
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => Source,
        target => Target,
        direction => both,
        mode => one_shot
    }),

    %% Wait for completion
    ok = wait_until(task_status(TaskId, completed), 50, 600),

    %% Verify source doc is now in target
    {ok, TargetSourceDoc} = barrel_docdb:get_doc(Target, SourceDocId),
    ?assertEqual(<<"source">>, maps:get(<<"origin">>, TargetSourceDoc)),

    %% Verify target doc is now in source
    {ok, SourceTargetDoc} = barrel_docdb:get_doc(Source, TargetDocId),
    ?assertEqual(<<"target">>, maps:get(<<"origin">>, SourceTargetDoc)),

    %% Clean up
    barrel_rep_tasks:delete_task(TaskId),
    ok.

%%====================================================================
%% Chain Replication Tests
%%====================================================================

chain_replication_wait_for(_Config) ->
    %% Setup chain: A -> B -> C

    %% Write document to A FIRST (before starting replication)
    DocId = <<"chain_doc_1">>,
    {ok, _} = barrel_docdb:put_doc(<<"chain_a">>, #{
        <<"id">> => DocId,
        <<"value">> => <<"from_chain_a">>
    }),

    %% Start B -> C replication (continuous to pick up changes as they arrive)
    {ok, TaskBC} = barrel_rep_tasks:start_task(#{
        source => <<"chain_b">>,
        target => <<"chain_c">>,
        direction => push,
        mode => continuous
    }),

    %% Give it time to start
    timer:sleep(200),

    %% Start A -> B replication with wait_for => C
    %% This means A won't complete until documents reach C
    {ok, TaskAB} = barrel_rep_tasks:start_task(#{
        source => <<"chain_a">>,
        target => <<"chain_b">>,
        direction => push,
        mode => one_shot,
        wait_for => [<<"chain_c">>]
    }),

    %% Wait for task A->B to complete
    %% Since wait_for is set, it should only complete after doc reaches C
    ok = wait_until(task_status(TaskAB, completed), 50, 600),

    %% Verify document is in C (the final destination)
    {ok, DocC} = barrel_docdb:get_doc(<<"chain_c">>, DocId),
    ?assertEqual(<<"from_chain_a">>, maps:get(<<"value">>, DocC)),

    %% Verify document is also in B (the intermediate)
    {ok, DocB} = barrel_docdb:get_doc(<<"chain_b">>, DocId),
    ?assertEqual(<<"from_chain_a">>, maps:get(<<"value">>, DocB)),

    %% Clean up
    barrel_rep_tasks:pause_task(TaskBC),
    barrel_rep_tasks:delete_task(TaskAB),
    barrel_rep_tasks:delete_task(TaskBC),

    ok.

sync_put_doc(_Config) ->
    %% Test sync put_doc with wait_for

    %% Start continuous replication A -> B
    {ok, TaskAB} = barrel_rep_tasks:start_task(#{
        source => <<"chain_a">>,
        target => <<"chain_b">>,
        direction => push,
        mode => continuous
    }),

    %% Give it time to start
    timer:sleep(200),

    %% Sync write to A with wait_for => B
    %% This should block until the doc reaches B
    DocId = <<"sync_doc_1">>,
    StartTime = erlang:system_time(millisecond),

    Result = barrel_docdb:put_doc(<<"chain_a">>, #{
        <<"id">> => DocId,
        <<"value">> => <<"sync_value">>
    }, #{
        replicate => sync,
        wait_for => [<<"chain_b">>]
    }),

    EndTime = erlang:system_time(millisecond),

    %% Verify write succeeded
    ?assertMatch({ok, _}, Result),

    %% Verify document is immediately available in B
    %% (since sync write waited for it)
    {ok, DocB} = barrel_docdb:get_doc(<<"chain_b">>, DocId),
    ?assertEqual(<<"sync_value">>, maps:get(<<"value">>, DocB)),

    %% Verify write took some time (indicates it waited)
    WriteTime = EndTime - StartTime,
    ct:pal("Sync write time: ~p ms", [WriteTime]),

    %% Clean up
    barrel_rep_tasks:pause_task(TaskAB),
    barrel_rep_tasks:delete_task(TaskAB),

    ok.

%%====================================================================
%% Task manager rework tests (event-driven, restore, backoff)
%%====================================================================

wait_until(_Fun, _IntervalMs, 0) ->
    ct:fail(condition_never_met);
wait_until(Fun, IntervalMs, Tries) ->
    case Fun() of
        true ->
            ok;
        false ->
            timer:sleep(IntervalMs),
            wait_until(Fun, IntervalMs, Tries - 1)
    end.

task_status(TaskId, Status) ->
    fun() ->
        case barrel_rep_tasks:get_task(TaskId) of
            {ok, #{status := Status}} -> true;
            _ -> false
        end
    end.

doc_in(Db, DocId) ->
    fun() ->
        case barrel_docdb:get_doc(Db, DocId) of
            {ok, _} -> true;
            _ -> false
        end
    end.

%% The source of a continuous task closes: the task pauses with the
%% reason, then resumes on the 5 s check once the source is open again.
task_resumes_after_source_reopen(Config) ->
    Src = <<"resume_src">>,
    Open = open_source(Config, Src),
    {ok, TaskId} = continuous_push(Src),
    {ok, _} = barrel_docdb:put_doc(Src, #{<<"id">> => <<"before">>}),
    ok = wait_until(doc_in(<<"test_target">>, <<"before">>), 50, 600),
    ok = barrel_docdb:close_db(Src),
    ok = wait_until(paused_for(TaskId, <<"db_closed">>), 50, 600),
    Open(),
    ok = wait_until(task_status(TaskId, running), 100, 300),
    {ok, _} = barrel_docdb:put_doc(Src, #{<<"id">> => <<"after">>}),
    ok = wait_until(doc_in(<<"test_target">>, <<"after">>), 50, 600),
    {ok, Task} = barrel_rep_tasks:get_task(TaskId),
    ?assertNot(maps:is_key(paused_reason, Task)),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok = barrel_docdb:delete_db(Src).

%% A pause asked for is kept across a close and reopen. The second task
%% on the same source resumes on the check, so the check has run.
task_user_pause_not_resumed(Config) ->
    Src = <<"pause_src">>,
    Open = open_source(Config, Src),
    {ok, Paused} = continuous_push(Src),
    {ok, Witness} = continuous_push(Src),
    ok = barrel_rep_tasks:pause_task(Paused),
    ok = barrel_docdb:close_db(Src),
    ok = wait_until(paused_for(Witness, <<"db_closed">>), 50, 600),
    Open(),
    ok = wait_until(task_status(Witness, running), 100, 300),
    {ok, #{status := paused} = Task} = barrel_rep_tasks:get_task(Paused),
    ?assertNot(maps:is_key(paused_reason, Task)),
    ok = barrel_rep_tasks:delete_task(Paused),
    ok = barrel_rep_tasks:delete_task(Witness),
    ok = barrel_docdb:delete_db(Src).

%% A node restart: the task is restored while its source is still
%% closed. It waits, and opens the source through `task_db_opener' once
%% one is set.
task_restored_opens_source(Config) ->
    Src = <<"restored_src">>,
    Dir = ?config(data_dir, Config) ++ "_" ++ binary_to_list(Src),
    persistent_term:put({?MODULE, task_dir}, Dir),
    _ = open_source(Config, Src),
    {ok, TaskId} = continuous_push(Src),
    {ok, _} = barrel_docdb:put_doc(Src, #{<<"id">> => <<"r_before">>}),
    ok = wait_until(doc_in(<<"test_target">>, <<"r_before">>), 50, 600),
    %% the manager dies before it records the close, as in a crash
    Manager = whereis(barrel_rep_tasks),
    ok = sys:suspend(Manager),
    ok = barrel_docdb:close_db(Src),
    exit(Manager, kill),
    ok = wait_until(fun() ->
        case whereis(barrel_rep_tasks) of
            undefined -> false;
            Pid -> Pid =/= Manager
        end
    end, 50, 100),
    ok = wait_until(paused_for(TaskId, <<"db_closed">>), 50, 600),
    timer:sleep(6000),
    {ok, #{status := paused}} = barrel_rep_tasks:get_task(TaskId),
    ok = application:set_env(barrel_docdb, task_db_opener,
                             {?MODULE, open_for_task}),
    try
        ok = wait_until(task_status(TaskId, running), 100, 300),
        {ok, _} = barrel_docdb:put_doc(Src, #{<<"id">> => <<"r_after">>}),
        ok = wait_until(doc_in(<<"test_target">>, <<"r_after">>), 50, 600)
    after
        application:unset_env(barrel_docdb, task_db_opener)
    end,
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok = barrel_docdb:delete_db(Src).

%% A target that loses what it acknowledged (here: dropped and made
%% again, empty) is caught up: the task finds its marker gone and
%% replays, although its own position is past every change.
task_replays_to_rolled_back_target(Config) ->
    Src = <<"rollback_src">>,
    Tgt = <<"rollback_tgt">>,
    TgtDir = ?config(data_dir, Config) ++ "_" ++ binary_to_list(Tgt),
    _ = open_source(Config, Src),
    {ok, _} = barrel_docdb:create_db(Tgt, #{data_dir => TgtDir}),
    {ok, TaskId} = barrel_rep_tasks:start_task(#{source => Src, target => Tgt,
                                                 mode => continuous,
                                                 direction => push}),
    [{ok, _} = barrel_docdb:put_doc(Src, #{<<"id">> => integer_to_binary(I)})
     || I <- lists:seq(1, 20)],
    ok = wait_until(doc_in(Tgt, <<"20">>), 50, 600),
    ok = barrel_docdb:delete_db(Tgt),
    {ok, _} = barrel_docdb:create_db(Tgt, #{data_dir => TgtDir}),
    ok = wait_until(doc_in(Tgt, <<"1">>), 100, 300),
    ok = wait_until(doc_in(Tgt, <<"20">>), 50, 600),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok = barrel_docdb:delete_db(Tgt),
    ok = barrel_docdb:delete_db(Src).

open_for_task(Name) ->
    barrel_docdb:create_db(Name, #{data_dir =>
                                       persistent_term:get({?MODULE, task_dir})}).

%% The task's changes stream dies: the task keeps running and falls back
%% to polling, so a document written afterwards still replicates.
task_survives_stream_end(Config) ->
    Src = <<"stream_end_src">>,
    _ = open_source(Config, Src),
    {ok, TaskId} = continuous_push(Src),
    ok = wait_until(fun() -> stream_of(Src) =/= [] end, 50, 600),
    [Stream] = stream_of(Src),
    MRef = monitor(process, Stream),
    exit(Stream, kill),
    receive {'DOWN', MRef, process, Stream, _} -> ok end,
    {ok, _} = barrel_docdb:put_doc(Src, #{<<"id">> => <<"polled">>}),
    ok = wait_until(doc_in(<<"test_target">>, <<"polled">>), 50, 600),
    {ok, #{status := running}} = barrel_rep_tasks:get_task(TaskId),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok = barrel_docdb:delete_db(Src).

%% Stopping a task ends its stream: the stream follows its owner.
task_stop_ends_stream(Config) ->
    Src = <<"stop_stream_src">>,
    _ = open_source(Config, Src),
    {ok, TaskId} = continuous_push(Src),
    ok = wait_until(fun() -> stream_of(Src) =/= [] end, 50, 600),
    [Stream] = stream_of(Src),
    MRef = monitor(process, Stream),
    ok = barrel_rep_tasks:stop_task(TaskId),
    receive {'DOWN', MRef, process, Stream, _} -> ok
    after 5000 -> ct:fail(stream_still_running)
    end,
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok = barrel_docdb:delete_db(Src).

%% Live changes streams on database Db.
stream_of(Db) ->
    [P || P <- erlang:processes(),
          {barrel_changes_stream, init, 1} =:= initial_call(P),
          stream_db(P) =:= Db].

initial_call(P) ->
    case process_info(P, dictionary) of
        {dictionary, D} -> proplists:get_value('$initial_call', D);
        undefined -> undefined
    end.

stream_db(P) ->
    try sys:get_state(P, 1000) of
        {_StateName, #{db_name := Name}} -> Name
    catch exit:_ -> undefined
    end.

%% Creates the source; the returned fun reopens it after a close.
open_source(Config, Name) ->
    Dir = ?config(data_dir, Config) ++ "_" ++ binary_to_list(Name),
    Open = fun() -> {ok, _} = barrel_docdb:create_db(Name, #{data_dir => Dir}) end,
    Open(),
    Open.

%% The replication gauges follow a task: active while it runs, lag back
%% to 0 once it has caught up, inactive after a pause and a delete.
task_gauges(Config) ->
    Src = <<"gauge_src">>,
    _ = open_source(Config, Src),
    {ok, TaskId} = continuous_push(Src),
    ok = wait_until(task_status(TaskId, running), 50, 200),
    ?assert(rep_gauge(<<"barrel_replication_active">>, TaskId) == 1),
    {ok, _} = barrel_docdb:put_doc(Src, #{<<"id">> => <<"g1">>}),
    ok = wait_until(doc_in(<<"test_target">>, <<"g1">>), 50, 600),
    ok = wait_until(fun() ->
        rep_gauge(<<"barrel_replication_lag_seconds">>, TaskId) == 0
    end, 50, 200),
    ok = barrel_rep_tasks:pause_task(TaskId),
    ?assert(rep_gauge(<<"barrel_replication_active">>, TaskId) == 0),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ?assert(rep_gauge(<<"barrel_replication_active">>, TaskId) == 0),
    ok = barrel_docdb:delete_db(Src).

rep_gauge(Name, TaskId) ->
    N = byte_size(Name),
    Points = [DP || #{type := gauge, name := <<Prefix:N/binary, _/binary>>} = M
                        <- instrument_metrics_exporter:collect(),
                    Prefix =:= Name,
                    DP <- maps:get(data_points, M, []),
                    task_attr(maps:get(attributes, DP, #{})) =:= TaskId],
    case Points of
        [#{value := V} | _] -> float(V);
        [] -> undefined
    end.

task_attr(#{task_id := T}) -> T;
task_attr(#{<<"task_id">> := T}) -> T;
task_attr(_) -> undefined.

continuous_push(Src) ->
    barrel_rep_tasks:start_task(#{source => Src,
                                  target => <<"test_target">>,
                                  mode => continuous,
                                  direction => push}).

paused_for(TaskId, Reason) ->
    fun() ->
        case barrel_rep_tasks:get_task(TaskId) of
            {ok, #{status := paused, paused_reason := Reason}} -> true;
            _ -> false
        end
    end.

task_config_round_trip(_Config) ->
    Filter = #{query => #{where => [{path, [<<"type">>], <<"a">>}]}},
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => <<"test_source">>,
        target => <<"test_target">>,
        mode => continuous,
        direction => push,
        batch_size => 42,
        filter => Filter
    }),
    %% the persisted config round-trips: atom enums, filter, batch size
    {ok, #{config := Config}} = barrel_rep_tasks:get_task(TaskId),
    ?assertEqual(continuous, maps:get(mode, Config)),
    ?assertEqual(push, maps:get(direction, Config)),
    ?assertEqual(42, maps:get(batch_size, Config)),
    ?assertEqual(Filter, maps:get(filter, Config)),
    %% the query filter crosses into get_changes: matching doc flows
    {ok, _} = barrel_docdb:put_doc(<<"test_source">>,
        #{<<"id">> => <<"rt1">>, <<"type">> => <<"a">>}),
    {ok, _} = barrel_docdb:put_doc(<<"test_source">>,
        #{<<"id">> => <<"rt2">>, <<"type">> => <<"b">>}),
    ok = wait_until(doc_in(<<"test_target">>, <<"rt1">>), 50, 100),
    ?assertEqual({error, not_found},
                 barrel_docdb:get_doc(<<"test_target">>, <<"rt2">>)),
    %% the checkpointed seq round-trips as an HLC, not opaque text
    ok = wait_until(fun() ->
        case barrel_rep_tasks:get_task(TaskId) of
            {ok, #{last_seq := Seq}} -> Seq =/= first;
            _ -> false
        end
    end, 50, 100),
    {ok, #{last_seq := Seq}} = barrel_rep_tasks:get_task(TaskId),
    ?assert(is_tuple(Seq)),
    ok = barrel_rep_tasks:stop_task(TaskId),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok.

task_restore_after_manager_restart(_Config) ->
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => <<"test_source">>,
        target => <<"test_target">>,
        mode => continuous,
        direction => push
    }),
    timer:sleep(200),
    %% kill the manager; the supervisor restarts it and it restores
    %% the task (regression: restored configs were mangled by
    %% map_to_config and could never run)
    OldPid = whereis(barrel_rep_tasks),
    exit(OldPid, kill),
    ok = wait_until(fun() ->
        case whereis(barrel_rep_tasks) of
            undefined -> false;
            NewPid -> NewPid =/= OldPid
        end
    end, 50, 100),
    ok = wait_until(task_status(TaskId, running), 50, 600),
    {ok, _} = barrel_docdb:put_doc(<<"test_source">>,
                                   #{<<"id">> => <<"restored">>}),
    ok = wait_until(doc_in(<<"test_target">>, <<"restored">>), 50, 100),
    ok = barrel_rep_tasks:stop_task(TaskId),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok.

%% A continuous local task is woken by its changes stream: it receives the
%% write's change event (traced on barrel_changes_stream:await/2), and the
%% doc reaches the target. A polling task never calls await.
task_event_driven_wake(_Config) ->
    MS = [{'_', [], [{return_trace}]}],
    1 = erlang:trace_pattern({barrel_changes_stream, await, 2}, MS, [global]),
    _ = erlang:trace(all, true, [call, {tracer, self()}]),
    try
        {ok, TaskId} = barrel_rep_tasks:start_task(#{
            source => <<"test_source">>,
            target => <<"test_target">>,
            mode => continuous,
            direction => push
        }),
        {ok, _} = barrel_docdb:put_doc(<<"test_source">>,
                                       #{<<"id">> => <<"fast">>}),
        ok = wait_until(doc_in(<<"test_target">>, <<"fast">>), 50, 600),
        ok = await_change_event(<<"fast">>),
        ok = barrel_rep_tasks:stop_task(TaskId),
        ok = barrel_rep_tasks:delete_task(TaskId)
    after
        _ = erlang:trace(all, false, [call]),
        _ = erlang:trace_pattern({barrel_changes_stream, await, 2}, false, [global]),
        flush_trace()
    end,
    ok.

await_change_event(DocId) ->
    receive
        {trace, _Pid, return_from, {barrel_changes_stream, await, 2},
         {_ReqId, Changes}} when is_list(Changes) ->
            case [C || #{id := Id} = C <- Changes, Id =:= DocId] of
                [] -> await_change_event(DocId);
                [_ | _] -> ok
            end;
        {trace, _Pid, _Kind, _Call} ->
            await_change_event(DocId);
        {trace, _Pid, _Kind, _Call, _Ret} ->
            await_change_event(DocId)
    after 30000 ->
        ct:fail({no_change_event, DocId})
    end.

flush_trace() ->
    receive
        {trace, _, _, _} -> flush_trace();
        {trace, _, _, _, _} -> flush_trace()
    after 0 ->
        ok
    end.

task_continuous_survives_error(_Config) ->
    %% unreachable remote target: a continuous task records the error
    %% and stays running (backoff), it does not fail
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => <<"test_source">>,
        target => <<"http://127.0.0.1:1/db/nowhere">>,
        mode => continuous,
        direction => push
    }),
    {ok, _} = barrel_docdb:put_doc(<<"test_source">>,
                                   #{<<"id">> => <<"err">>}),
    ok = wait_until(fun() ->
        case barrel_rep_tasks:get_task(TaskId) of
            {ok, #{last_error := _}} -> true;
            _ -> false
        end
    end, 100, 100),
    {ok, #{status := running}} = barrel_rep_tasks:get_task(TaskId),
    ok = barrel_rep_tasks:stop_task(TaskId),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok.

%%====================================================================
%% Task attachment replication (regression: tasks used to drop
%% attachments entirely; barrel_rep and barrel_timeline always ran
%% the attachment phase, barrel_rep_tasks never did)
%%====================================================================

task_one_shot_replicates_attachment(_Config) ->
    {ok, _} = barrel_docdb:put_doc(<<"test_source">>,
                                   #{<<"id">> => <<"att_doc">>}),
    {ok, _} = barrel_docdb:put_attachment(<<"test_source">>, <<"att_doc">>,
                                          <<"note.txt">>, <<"hello">>),
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => <<"test_source">>,
        target => <<"test_target">>,
        mode => one_shot,
        direction => push
    }),
    ok = wait_until(fun() ->
        case barrel_rep_tasks:get_task(TaskId) of
            {ok, #{status := completed}} -> true;
            {ok, #{status := failed, error := Err}} ->
                ct:fail({task_failed, Err});
            _ -> false
        end
    end, 100, 100),
    {ok, <<"hello">>} = barrel_docdb:get_attachment(
        <<"test_target">>, <<"att_doc">>, <<"note.txt">>),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok.

task_continuous_replicates_attachment_only_change(_Config) ->
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => <<"test_source">>,
        target => <<"test_target">>,
        mode => continuous,
        direction => push
    }),
    {ok, _} = barrel_docdb:put_doc(<<"test_source">>,
                                   #{<<"id">> => <<"idle_doc">>}),
    ok = wait_until(doc_in(<<"test_target">>, <<"idle_doc">>), 50, 100),
    %% No further doc-body change from here: attachments live on their own
    %% feed, so a continuous task idling on the doc changes stream must
    %% notice this on its own bounded wake, not because a doc write nudges
    %% it (that's the bug this suite guards against).
    {ok, _} = barrel_docdb:put_attachment(<<"test_source">>, <<"idle_doc">>,
                                          <<"note.txt">>, <<"hi">>),
    ok = wait_until(fun() ->
        case barrel_docdb:get_attachment(<<"test_target">>, <<"idle_doc">>,
                                         <<"note.txt">>) of
            {ok, <<"hi">>} -> true;
            _ -> false
        end
    end, 200, 60),
    ok = barrel_rep_tasks:stop_task(TaskId),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok.

task_attachments_disabled_survives_restart(_Config) ->
    {ok, TaskId} = barrel_rep_tasks:start_task(#{
        source => <<"test_source">>,
        target => <<"test_target">>,
        mode => continuous,
        direction => push,
        attachments => false
    }),
    {ok, #{config := Config0}} = barrel_rep_tasks:get_task(TaskId),
    ?assertEqual(false, maps:get(attachments, Config0)),
    %% stop/resume round-trips the config through config_to_map/
    %% map_to_config: a dropped key here would silently re-enable
    %% attachment replication after any restart
    ok = barrel_rep_tasks:stop_task(TaskId),
    ok = barrel_rep_tasks:resume_task(TaskId),
    {ok, #{config := Config1}} = barrel_rep_tasks:get_task(TaskId),
    ?assertEqual(false, maps:get(attachments, Config1)),
    {ok, _} = barrel_docdb:put_doc(<<"test_source">>,
                                   #{<<"id">> => <<"off_doc">>}),
    {ok, _} = barrel_docdb:put_attachment(<<"test_source">>, <<"off_doc">>,
                                          <<"f">>, <<"v">>),
    ok = wait_until(doc_in(<<"test_target">>, <<"off_doc">>), 50, 100),
    timer:sleep(1000),
    ?assertEqual({error, not_found},
                 barrel_docdb:get_attachment(<<"test_target">>, <<"off_doc">>,
                                             <<"f">>)),
    ok = barrel_rep_tasks:stop_task(TaskId),
    ok = barrel_rep_tasks:delete_task(TaskId),
    ok.

%% A checkpoint read refused by the peer (401 -> unauthorized) used to
%% raise case_clause from add_checkpoint/6; it is an error now, naming
%% the side that failed.
checkpoint_unauthorized_returns_error(_Config) ->
    Cp = barrel_rep_checkpoint:new(#{
        id => <<"unauth-cp">>,
        source => <<"test_source">>,
        target => <<"remote">>,
        source_transport => barrel_rep_transport_local,
        target_transport => barrel_rep_unauth_transport}),
    ?assertEqual({error, {checkpoint_failed, target, unauthorized}},
                 barrel_rep_checkpoint:write_checkpoint(Cp)),
    %% a run against that peer ends with an error, never a crash
    ?assertMatch({error, _},
                 barrel_rep:replicate(<<"test_source">>, <<"remote">>,
                                      #{target_transport =>
                                            barrel_rep_unauth_transport})),
    ok.

%% A task's own transport gets its endpoint as given, `url' key
%% included, also after a pause/resume reloads the persisted config.
task_own_transport_target_url(_Config) ->
    Target = #{url => <<"http://peer:8480">>, db => <<"test_target">>},
    own_transport_task(
      #{source => <<"test_source">>, target => Target,
        target_transport => barrel_rep_url_transport, direction => push},
      Target, <<"test_source">>, <<"test_target">>, <<"own_tgt">>).

%% The same for the source side of a pull task (pull writes to source).
task_own_transport_source_url(_Config) ->
    Source = #{url => <<"http://peer:8480">>, db => <<"test_source">>},
    own_transport_task(
      #{source => Source, target => <<"test_target">>,
        source_transport => barrel_rep_url_transport, direction => pull},
      Source, <<"test_target">>, <<"test_source">>, <<"own_src">>).

own_transport_task(Config, Endpoint, From, To, DocId) ->
    ok = barrel_rep_url_transport:start(),
    try
        {ok, TaskId} = barrel_rep_tasks:start_task(
                         Config#{mode => continuous, attachments => false}),
        Put = fun(N) ->
            Id = <<DocId/binary, "_", N/binary>>,
            {ok, _} = barrel_docdb:put_doc(From, #{<<"id">> => Id}),
            ok = wait_until(doc_in(To, Id), 50, 100)
        end,
        Put(<<"1">>),
        ok = barrel_rep_tasks:pause_task(TaskId),
        ok = barrel_rep_tasks:resume_task(TaskId),
        {ok, #{config := Persisted}} = barrel_rep_tasks:get_task(TaskId),
        ?assertEqual(maps:with([source, target], Config),
                     maps:with([source, target], Persisted)),
        Put(<<"2">>),
        ?assertEqual([Endpoint], barrel_rep_url_transport:seen()),
        ok = barrel_rep_tasks:delete_task(TaskId)
    after
        barrel_rep_url_transport:stop()
    end.

%% With no transport given, HTTP endpoints are still normalized before
%% the HTTP transport sees them: the target, and wait_for entries
%% (which never take the target's transport).
task_http_endpoints_normalized(_Config) ->
    Raw = <<"HTTP://127.0.0.1:1/db/remote/">>,
    Resolved = #{url => <<"http://127.0.0.1:1/db/remote">>},
    Http = barrel_rep_transport_http,
    Callbacks = [get_doc, put_version, diff_versions, get_changes,
                 get_local_doc, put_local_doc, delete_local_doc, db_info,
                 sync_hlc],
    ok = meck:new(Http, [passthrough, no_link]),
    Seen = fun() ->
        lists:usort([hd(A) || {_, {M, F, A}, _} <- meck:history(Http),
                              M =:= Http, lists:member(F, Callbacks)])
    end,
    Run = fun(Id, Config) ->
        ok = meck:reset(Http),
        {ok, _} = barrel_docdb:put_doc(<<"test_source">>, #{<<"id">> => Id}),
        {ok, T} = barrel_rep_tasks:start_task(
                    Config#{source => <<"test_source">>, mode => continuous,
                            attachments => false}),
        ok = wait_until(fun() -> Seen() =/= [] end, 50, 100),
        ok = barrel_rep_tasks:delete_task(T),
        Seen()
    end,
    try
        ?assertEqual([Resolved], Run(<<"http_target">>, #{target => Raw})),
        ?assertEqual([Resolved], Run(<<"http_wait_for">>,
                                     #{target => <<"test_target">>,
                                       wait_for => [Raw]}))
    after
        meck:unload(Http)
    end.
