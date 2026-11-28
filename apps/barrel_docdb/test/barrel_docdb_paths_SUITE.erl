%% Reserved paths and database path claims exclude each other in either
%% order, through deletion, closed restores, branches and a restart of
%% the registry.
-module(barrel_docdb_paths_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2,
         end_per_testcase/2]).
-export([normalize_and_overlap/1, reserve_refuses_open_db/1, claim_refuses_reserved/1,
         sibling_paths_ok/1, docdb_data_dir_refused/1, closed_db_remembered/1,
         delete_refused_in_reserved/1, delete_keeps_claim/1, restore_closed_records/1,
         restore_into_reserved/1, branch_into_reserved/1, registry_restart/1,
         owner_exit_frees/1, static_reservation/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [normalize_and_overlap, reserve_refuses_open_db, claim_refuses_reserved,
     sibling_paths_ok, docdb_data_dir_refused, closed_db_remembered,
     delete_refused_in_reserved, delete_keeps_claim, restore_closed_records,
     restore_into_reserved, branch_into_reserved, registry_restart,
     owner_exit_frees, static_reservation].

init_per_suite(Config) ->
    _ = application:load(barrel_docdb),
    ok = application:set_env(barrel_docdb, data_dir,
                             filename:join(?config(priv_dir, Config), "default")),
    {ok, _} = application:ensure_all_started(barrel_docdb),
    Config.

end_per_suite(_Config) ->
    _ = application:stop(barrel_docdb),
    ok.

init_per_testcase(Case, Config) ->
    Dir = filename:join(?config(priv_dir, Config), atom_to_list(Case)),
    ok = filelib:ensure_path(Dir),
    [{dir, Dir} | Config].

end_per_testcase(_Case, _Config) ->
    meck:unload(),
    [barrel_docdb:delete_db(N) || N <- barrel_docdb:list_dbs(), not is_internal(N)],
    ok.

is_internal(<<"_", _/binary>>) -> true;
is_internal(_) -> false.

%%====================================================================
%% Cases
%%====================================================================

normalize_and_overlap(_Config) ->
    N = fun barrel_docdb_paths:normalize/1,
    ?assertEqual(N("/a/b"), N("/a/./c/../b")),
    ?assert(barrel_docdb_paths:overlaps(N("/d/design"), N("/d/design/x"))),
    ?assert(barrel_docdb_paths:overlaps(N("/d"), N("/d/design"))),
    ?assertNot(barrel_docdb_paths:overlaps(N("/d/design"), N("/d/designs"))),
    ?assertNot(barrel_docdb_paths:overlaps(N("/d/a"), N("/d/b"))).

%% A database first: its path, a directory containing it and one inside
%% it cannot be reserved.
reserve_refuses_open_db(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"held">>, #{data_dir => Dir}),
    Path = filename:join(Dir, "held"),
    {error, {path_in_use, {db, <<"held">>}}} = barrel_docdb:reserve_path(Path),
    {error, {path_in_use, _}} = barrel_docdb:reserve_path(Dir),
    {error, {path_in_use, _}} = barrel_docdb:reserve_path(filename:join(Path, "inner")).

%% A reservation first: no database opens at, above or under it.
claim_refuses_reserved(Config) ->
    Dir = ?config(dir, Config),
    Root = filename:join(Dir, "root"),
    ok = barrel_docdb:reserve_path(Root),
    {error, {reserved_path, _}} = barrel_docdb:create_db(<<"root">>, #{data_dir => Dir}),
    {error, {reserved_path, _}} = barrel_docdb:create_db(<<"x">>, #{data_dir => Root}),
    {error, {reserved_path, _}} =
        barrel_docdb:create_db(<<"y">>, #{data_dir => filename:join(Root, "sub")}),
    ?assertEqual({ok, []}, file:list_dir(Dir)),
    ok = barrel_docdb:release_path(Root).

%% The remembered data_dir is a parent: databases next to the root are
%% not refused, and the root can be reserved next to them.
sibling_paths_ok(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"other">>, #{data_dir => Dir}),
    ok = barrel_docdb:close_db(<<"other">>),
    ok = barrel_docdb:reserve_path(filename:join(Dir, "root")),
    {ok, _} = barrel_docdb:create_db(<<"another">>, #{data_dir => Dir}),
    ok = barrel_docdb:release_path(filename:join(Dir, "root")).

docdb_data_dir_refused(_Config) ->
    {ok, Default} = application:get_env(barrel_docdb, data_dir),
    {error, {path_in_use, {db_data_dir, _}}} =
        barrel_docdb:reserve_path(filename:join(Default, "design")),
    {error, {path_in_use, {db_data_dir, _}}} =
        barrel_docdb:reserve_path(filename:dirname(Default)).

%% A closed database with a remembered data_dir keeps its path until it
%% is deleted.
closed_db_remembered(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"shut">>, #{data_dir => Dir}),
    ok = barrel_docdb:close_db(<<"shut">>),
    Path = filename:join(Dir, "shut"),
    {error, {path_in_use, {closed_db, <<"shut">>}}} = barrel_docdb:reserve_path(Path),
    ok = barrel_docdb:delete_db(<<"shut">>),
    ok = barrel_docdb:reserve_path(Path),
    ok = barrel_docdb:release_path(Path).

%% delete_db never removes a reserved directory, located by option.
delete_refused_in_reserved(Config) ->
    Dir = ?config(dir, Config),
    Root = filename:join(Dir, "root"),
    ok = file:make_dir(Root),
    ok = file:write_file(filename:join(Root, "keep"), <<"x">>),
    ok = barrel_docdb:reserve_path(Root),
    {error, {reserved_path, _}} = barrel_docdb:delete_db(<<"root">>, #{data_dir => Dir}),
    {ok, <<"x">>} = file:read_file(filename:join(Root, "keep")),
    ok = barrel_docdb:release_path(Root).

%% The claim is held while the files are removed.
delete_keeps_claim(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"going">>, #{data_dir => Dir}),
    Path = filename:join(Dir, "going"),
    Self = self(),
    ok = meck:new(barrel_docdb_paths, [passthrough]),
    ok = meck:expect(barrel_docdb_paths, check, fun(Ref) ->
        Self ! {checking, self()},
        receive go -> meck:passthrough([Ref]) end
    end),
    Deleter = spawn_link(fun() -> Self ! {deleted, barrel_docdb:delete_db(<<"going">>)} end),
    receive {checking, Deleter} -> ok after 5000 -> error(no_delete) end,
    {error, {path_in_use, {delete, <<"going">>}}} = barrel_docdb:reserve_path(Path),
    Deleter ! go,
    receive {deleted, ok} -> ok after 5000 -> error(not_deleted) end,
    ?assertNot(filelib:is_dir(Path)),
    meck:unload(barrel_docdb_paths),
    ok = barrel_docdb:reserve_path(Path),
    ok = barrel_docdb:release_path(Path).

%% restore(open => false) leaves a closed database that owns its path,
%% also after docdb restarts.
restore_closed_records(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"src">>, #{data_dir => Dir}),
    {ok, _} = barrel_docdb:put_doc(<<"src">>, #{<<"id">> => <<"a">>}),
    Backup = filename:join(Dir, "backup"),
    {ok, _} = barrel_docdb:backup_db(<<"src">>, Backup),
    Into = filename:join(Dir, "restored"),
    {ok, DbPath} = barrel_db_backup:restore(Backup, <<"copy">>,
                                            #{data_dir => Into, open => false}),
    {error, {path_in_use, {closed_db, <<"copy">>}}} = barrel_docdb:reserve_path(DbPath),
    ok = application:stop(barrel_docdb),
    {ok, _} = application:ensure_all_started(barrel_docdb),
    {error, {path_in_use, {closed_db, <<"copy">>}}} = barrel_docdb:reserve_path(DbPath),
    ok = barrel_docdb:delete_db(<<"copy">>).

restore_into_reserved(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"src2">>, #{data_dir => Dir}),
    Backup = filename:join(Dir, "backup"),
    {ok, _} = barrel_docdb:backup_db(<<"src2">>, Backup),
    Root = filename:join(Dir, "root"),
    ok = file:make_dir(Root),
    ok = file:write_file(filename:join(Root, "keep"), <<"x">>),
    ok = barrel_docdb:reserve_path(Root),
    {error, {reserved_path, _}} =
        barrel_db_backup:restore(Backup, <<"copy2">>, #{data_dir => Root, open => false}),
    {error, {reserved_path, _}} =
        barrel_db_backup:restore(Backup, <<"root">>, #{data_dir => Dir, open => false}),
    ?assertEqual({ok, ["keep"]}, file:list_dir(Root)),
    ok = barrel_docdb:release_path(Root).

branch_into_reserved(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"trunk">>, #{data_dir => Dir}),
    Root = filename:join(Dir, "root"),
    ok = barrel_docdb:reserve_path(Root),
    {error, {reserved_path, _}} =
        barrel_docdb:branch_db(<<"trunk">>, <<"twig">>, #{data_dir => Root}),
    ?assertNot(filelib:is_file(filename:join(Root, "twig"))),
    ok = barrel_docdb:release_path(Root).

%% After its restart the registry knows the running and the closed
%% databases again before it grants a reservation.
registry_restart(Config) ->
    Dir = ?config(dir, Config),
    {ok, _} = barrel_docdb:create_db(<<"live">>, #{data_dir => Dir}),
    {ok, _} = barrel_docdb:create_db(<<"asleep">>, #{data_dir => Dir}),
    ok = barrel_docdb:close_db(<<"asleep">>),
    Old = whereis(barrel_docdb_paths),
    exit(Old, kill),
    ok = wait_for(fun() -> is_pid(whereis(barrel_docdb_paths))
                               andalso whereis(barrel_docdb_paths) =/= Old end),
    {error, {path_in_use, {db, <<"live">>}}} =
        barrel_docdb:reserve_path(filename:join(Dir, "live")),
    {error, {path_in_use, {closed_db, <<"asleep">>}}} =
        barrel_docdb:reserve_path(filename:join(Dir, "asleep")),
    {ok, _} = barrel_docdb:put_doc(<<"live">>, #{<<"id">> => <<"b">>}).

owner_exit_frees(Config) ->
    Root = filename:join(?config(dir, Config), "root"),
    Self = self(),
    Owner = spawn(fun() -> Self ! {reserved, barrel_docdb:reserve_path(Root)},
                           receive stop -> ok end end),
    receive {reserved, ok} -> ok end,
    {error, {reserved_path, _}} = barrel_docdb:create_db(<<"x">>, #{data_dir => Root}),
    Owner ! stop,
    ok = wait_for(fun() ->
        not lists:member(Root, maps:get(reserved, barrel_docdb_paths:info()))
    end),
    {ok, _} = barrel_docdb:create_db(<<"x">>, #{data_dir => Root}).

%% The app env reservation holds from the start, and reserving it again
%% at run time succeeds.
static_reservation(Config) ->
    Root = filename:join(?config(dir, Config), "root"),
    ok = application:stop(barrel_docdb),
    ok = application:set_env(barrel_docdb, reserved_paths, [Root]),
    try
        {ok, _} = application:ensure_all_started(barrel_docdb),
        {error, {reserved_path, _}} =
            barrel_docdb:create_db(<<"x">>, #{data_dir => Root}),
        ok = barrel_docdb:reserve_path(Root)
    after
        ok = application:stop(barrel_docdb),
        ok = application:unset_env(barrel_docdb, reserved_paths),
        {ok, _} = application:ensure_all_started(barrel_docdb)
    end.

wait_for(Fun) ->
    wait_for(Fun, 200).

wait_for(_Fun, 0) -> {error, timeout};
wait_for(Fun, N) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(25), wait_for(Fun, N - 1)
    end.
