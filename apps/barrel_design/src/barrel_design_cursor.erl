%% @doc Pinned read cursors: a RocksDB snapshot of a view's store, held
%% so every page of one read comes from the same checkpoint and
%% generation. Kept in a public table owned by barrel_design_dbs; the
%% database's process creates, expires and evicts its own, and releases
%% them all before it closes its store.
-module(barrel_design_cursor).

-export([new_table/0, pin/7, insert/8, lookup/1, release/1, release_db/1, release_views/2,
         release_owner/1, expire/2, evict/2, modules/1]).

-define(T, barrel_design_cursors).

%% {Id, Db, Instance, ViewId, Generation, Snapshot, LastUsed, Modules,
%%  Activation, Owner}: the activation the read started under, and the
%% database process that holds the snapshot's store.
-spec new_table() -> ok.
new_table() ->
    ?T = ets:new(?T, [named_table, public, set, {read_concurrency, true},
                      {write_concurrency, true}]),
    ok.

%% @doc Ask the database process to keep a reader's snapshot as a
%% cursor. It is refused (`{error, revoked}') unless the activation the
%% read started under is still the design's current one.
-spec pin(pid(), binary(), binary(), non_neg_integer(), term(), [binary()], term()) ->
    {ok, pos_integer()} | {error, term()}.
pin(Worker, Inst, Vid, Gen, Snap, Modules, Activation) ->
    barrel_design_db:call(Worker, {pin, Inst, Vid, Gen, Snap, Modules, Activation}).

%% A cursor holds the modules its generation runs: their bytes stay in
%% the catalog until it is released.
-spec insert(binary(), binary(), binary(), non_neg_integer(), term(), [binary()], term(),
             pid()) -> pos_integer().
insert(Db, Inst, Vid, Gen, Snap, Modules, Activation, Owner) ->
    %% monotonic: cursors used in the same millisecond evict oldest first
    Id = erlang:unique_integer([positive, monotonic]),
    true = ets:insert(?T, {Id, Db, Inst, Vid, Gen, Snap, now_ms(), Modules, Activation, Owner}),
    Id.

%% @doc The modules a database's open cursors hold.
-spec modules(binary()) -> [binary()].
modules(Db) ->
    lists:usort(lists:append(ets:select(?T, [{{'_', Db, '_', '_', '_', '_', '_', '$1', '_', '_'},
                                              [], ['$1']}]))).

-spec lookup(term()) -> {ok, map()} | error.
lookup(Id) when is_integer(Id) ->
    %% the table goes while its owner restarts: the cursor is gone too
    try ets:lookup(?T, Id) of
        [{Id, Db, Inst, Vid, Gen, Snap, _, _, Activation, _}] ->
            _ = ets:update_element(?T, Id, {7, now_ms()}),
            {ok, #{db => Db, instance => Inst, vid => Vid, gen => Gen, snap => Snap,
                   activation => Activation}};
        [] ->
            error
    catch
        error:badarg -> error
    end;
lookup(_) ->
    error.

-spec release(term()) -> ok.
release(Id) ->
    case ets:take(?T, Id) of
        [{_, _, _, _, _, Snap, _, _, _, _}] -> barrel_design_store:release(Snap);
        [] -> ok
    end.

%% @doc Release every cursor of a database: its store is closing.
-spec release_db(binary()) -> ok.
release_db(Db) ->
    [release(Id) || Id <- ets:select(?T, [{{'$1', Db, '_', '_', '_', '_', '_', '_', '_', '_'},
                                           [], ['$1']}])],
    ok.

%% @doc Release the cursors a database process held: it is gone.
-spec release_owner(pid()) -> ok.
release_owner(Owner) ->
    [release(Id) || Id <- ets:select(?T, [{{'$1', '_', '_', '_', '_', '_', '_', '_', '_', Owner},
                                           [], ['$1']}])],
    ok.

%% @doc Release the cursors of some views: their design is gone.
-spec release_views(binary(), [binary()]) -> ok.
release_views(Db, Vids) ->
    [release(Id) || {Id, Vid} <- ets:select(?T, [{{'$1', Db, '_', '$2', '_', '_', '_', '_', '_',
                                                   '_'}, [], [{{'$1', '$2'}}]}]),
                    lists:member(Vid, Vids)],
    ok.

%% @doc Release the database's cursors unused for `Ttl' milliseconds.
-spec expire(binary(), non_neg_integer()) -> ok.
expire(Db, Ttl) ->
    Before = now_ms() - Ttl,
    [release(Id) || Id <- ets:select(?T, [{{'$1', Db, '_', '_', '_', '_', '$2', '_', '_', '_'},
                                           [{'<', '$2', Before}], ['$1']}])],
    ok.

%% @doc Release the least recently used cursors of a database until it
%% holds fewer than `Max'.
-spec evict(binary(), pos_integer()) -> ok.
evict(Db, Max) ->
    Held = ets:select(?T, [{{'$1', Db, '_', '_', '_', '_', '$2', '_', '_', '_'}, [],
                            [{{'$2', '$1'}}]}]),
    case length(Held) - Max + 1 of
        N when N > 0 -> [release(Id) || {_, Id} <- lists:sublist(lists:sort(Held), N)], ok;
        _ -> ok
    end.

now_ms() ->
    erlang:monotonic_time(millisecond).
