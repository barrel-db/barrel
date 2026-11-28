%% @doc Versioned designs with automatically maintained views.
%%
%% A design packages named views for a database. Each view selects
%% documents with a BQL predicate and builds ordered key/value rows,
%% either with a native projection or with a Wasm map run under fresh
%% state, finite fuel, a deadline and memory limits.
-module(barrel_design).

-export([install/3, uninstall/2, list/1, module/1]).
-export([query/3, release_cursor/2, refresh/2, refresh/3, rebuild/2, status/2]).
-export([preview/3, preview/4]).

-define(DEFAULT_TIMEOUT, 1000).

-type view_ref() :: {Design :: binary(), View :: binary()}.
-type checkpoint() :: #{instance_id := binary(), last_seq := binary()}.
-export_type([view_ref/0, checkpoint/0]).

%% Previews count against the node's guest budget under this name.
-define(PREVIEW, <<"_preview">>).

%%====================================================================
%% Designs
%%====================================================================

%% @doc Install a named, versioned design in an open database. Modules
%% maps each referenced module digest (SHA-256 of its `.wasm' bytes) to
%% the module: its bytes, or `{wat, Text}', which is encoded to its
%% canonical bytes first (see module/1). Modules already stored need not
%% be passed again. Everything is checked before anything is written: the
%% manifest, the digests, and each module against the views that use it.
%%
%% Returns once the design is stored and its views are scheduled to
%% build. Installing the same version again changes nothing; a higher
%% version keeps the rows of every view whose signature is unchanged and
%% rebuilds the others in a new generation, the old one serving reads
%% until the new one has caught up.
-spec install(binary(), map(), #{binary() => binary() | {wat, binary()} | {wasm, binary()}}) ->
    {ok, map()} | {error, term()}.
install(Db, Design, Modules0) when is_binary(Db), is_map(Design), is_map(Modules0) ->
    case module_bytes(Modules0) of
        {ok, Modules} ->
            with_worker(Db, fun(Pid) -> barrel_design_db:install(Pid, Design, Modules) end, 3);
        {error, _} = Error ->
            Error
    end.

%% The database's process, started for an install; one that stops on its
%% own during the call is replaced.
with_worker(Db, Fun, Tries) ->
    case barrel_design_dbs:ensure(Db, install) of
        {ok, Pid} ->
            case Fun(Pid) of
                {error, worker_gone} when Tries > 1 -> with_worker(Db, Fun, Tries - 1);
                {error, worker_gone} -> {error, db_not_open};
                Other -> Other
            end;
        {error, _} = Error ->
            Error
    end.

module_bytes(Modules) ->
    maps:fold(fun(Digest, Source, {ok, Acc}) ->
                      case module(Source) of
                          {ok, _, Bytes} -> {ok, Acc#{Digest => Bytes}};
                          {error, _} = Error -> Error
                      end;
                 (_, _, Error) -> Error
              end, {ok, #{}}, Modules).

%% @doc The bytes a design stores for a module and the digest it names
%% the module by. `{wat, Text}' is encoded with erlang_wasm's canonical
%% encoder, which writes no names: comments, layout and `$identifiers'
%% leave the digest unchanged. `{wasm, Bytes}' or plain bytes are kept as
%% they are, so a compiler's output keeps its own digest.
-spec module({wat, binary() | string()} | {wasm, binary()} | binary()) ->
    {ok, Digest :: binary(), Bytes :: binary()} | {error, term()}.
module({wat, Text}) when is_list(Text) ->
    module({wat, unicode:characters_to_binary(Text)});
module({wat, Text}) when is_binary(Text) ->
    case wasm:encode({wat, Text}) of
        {ok, Bytes} -> {ok, crypto:hash(sha256, Bytes), Bytes};
        {error, E} -> {error, {invalid_module, wat, E}}
    end;
module({wasm, Bytes}) when is_binary(Bytes) ->
    module(Bytes);
module(Bytes) when is_binary(Bytes) ->
    {ok, crypto:hash(sha256, Bytes), Bytes};
module(Other) ->
    {error, {invalid_module, Other}}.

%% @doc Remove a design, its views and their rows.
-spec uninstall(binary(), binary()) -> ok | {error, term()}.
uninstall(Db, Name) ->
    case attached(Db) of
        {ok, #{pid := Pid}} ->
            case barrel_design_db:uninstall(Pid, Name) of
                {error, worker_gone} -> {error, not_found};
                Other -> Other
            end;
        {error, _} = Error -> Error
    end.

%% @doc Installed designs by name.
-spec list(binary()) -> {ok, #{binary() => map()}} | {error, term()}.
list(Db) ->
    case attached(Db) of
        {ok, #{designs := Designs}} -> {ok, Designs};
        {error, _} -> barrel_design_catalog:designs(Db)
    end.

%%====================================================================
%% Reads
%%====================================================================

%% @doc Read a view. Selection: `key', `key_prefix' (whole leading
%% components), `start_key' and `end_key' (with `inclusive_end', default
%% true). `limit' rows (default 100, at most 10000) and a `continuation'
%% from the previous page. `reduce' (default: the view has a reducer)
%% totals with `_sum' or `_count', per group of the first `group_level'
%% key components (0, the default, for one total; `exact' for whole
%% keys); `max_scan' bounds the rows one call folds.
%%
%% A view with `build => on_first_read' is not built at install: its
%% first query answers `{error, {building, Checkpoint}}' and starts it,
%% and a refresh or a `wait_for' read starts it and waits.
%%
%% `freshness': `stale' (default) answers from the last complete
%% generation at once; `{wait_for, Checkpoint}' first waits, up to
%% `timeout_ms' (default 1000), until the view covers that database
%% write. `authorize', a fun of the database name returning `ok', must
%% allow the caller to read the whole database: a view exposes data from
%% every document it indexes.
%%
%% Returns rows and `#{generation, checkpoint, status, continuation}'.
%% Before the first build completes: `{error, {building, Checkpoint}}'.
%%
%% A page followed by more pins its snapshot in a cursor: later pages,
%% read with its `continuation', see the same checkpoint and generation
%% even while the view moves on or switches generation. A continuation
%% resumes only the read it came from (same view, instance and selecting
%% options; timing and budget options may differ) on the node that
%% issued it, else `{error, invalid_continuation}'. A cursor unused for
%% `cursor_ttl_ms' (default 30000) or evicted beyond `max_cursors' per
%% database (default 256) answers `{error, stale_cursor}'. `pin => true'
%% keeps the cursor even for a last page and adds `page_start', a token
%% for the first row of the page; release_cursor/2 frees a cursor early.
-spec query(binary(), view_ref(), map()) -> {ok, [map()], map()} | {error, term()}.
query(Db, {Design, View}, Opts) when is_binary(Db), is_map(Opts) ->
    case authorize(Db, Opts) of
        ok ->
            case view_entry(Db, Design, View) of
                {ok, Entry} when is_map_key(continuation, Opts) ->
                    %% the cursor's snapshot fixes what the read sees
                    resume(Entry, maps:get(continuation, Opts), Opts);
                {ok, #{pid := Pid} = Entry} ->
                    case freshness(Pid, Opts) of
                        ok ->
                            case first_page(Entry, Opts) of
                                {error, {building, _}} = Building ->
                                    %% a dormant view starts on its first query
                                    ok = barrel_design_view:start(Pid),
                                    Building;
                                Result ->
                                    Result
                            end;
                        {error, _} = Error -> Error
                    end;
                {error, _} = Error -> Error
            end;
        {error, _} = Error -> Error
    end.

authorize(Db, #{authorize := Fun}) when is_function(Fun, 1) ->
    case Fun(Db) of
        ok -> ok;
        {error, _} = Error -> Error;
        Other -> {error, {unauthorized, Other}}
    end;
authorize(_Db, _Opts) ->
    ok.

freshness(Pid, #{freshness := {wait_for, Target}} = Opts) ->
    case barrel_design_view:wait_for(Pid, Target, deadline(Opts)) of
        {ok, _} -> ok;
        {error, _} = Error -> Error
    end;
freshness(_Pid, #{freshness := stale}) -> ok;
freshness(_Pid, #{freshness := Other}) -> {error, {invalid_freshness, Other}};
freshness(_Pid, _Opts) -> ok.

%% A page that may be followed pins its snapshot as a cursor, so every
%% later page reads the same checkpoint and generation; `pin => true'
%% keeps it even for a single page and returns `page_start'.
first_page(#{store := Store} = Entry, Opts) ->
    try barrel_design_store:snapshot(Store) of
        {ok, Snap} ->
            case page(Entry, Snap, any, #{}, Opts) of
                {ok, Rows, Meta, Ctx} ->
                    case maps:is_key(next, Ctx) orelse maps:get(pin, Opts, false) of
                        true ->
                            case pin(Entry, Ctx, Snap) of
                                {ok, Id} -> {ok, Rows, with_tokens(Entry, Meta, Id, Ctx, Opts)};
                                {error, _} = Error -> barrel_design_store:release(Snap), Error
                            end;
                        false ->
                            barrel_design_store:release(Snap),
                            {ok, Rows, Meta}
                    end;
                {error, _} = Error ->
                    barrel_design_store:release(Snap),
                    Error
            end;
        {error, _} = Error -> Error
    catch
        error:badarg -> {error, unavailable}
    end.

resume(#{instance := Inst, design := D, view := V, vid := Vid} = Entry, Token, Opts) ->
    case barrel_design_token:decode(Token) of
        {ok, #{<<"i">> := Inst, <<"d">> := D, <<"w">> := V, <<"c">> := Id, <<"g">> := G,
               <<"h">> := Hash, <<"n">> := Now, <<"p">> := P}} ->
            case barrel_design_cursor:lookup(Id) of
                {ok, #{vid := Vid, instance := Inst, gen := G, snap := Snap}} ->
                    try page(Entry, Snap, G, (position(P))#{now => Now, hash => Hash}, Opts) of
                        {ok, Rows, Meta, Ctx} ->
                            Keep = maps:is_key(next, Ctx) orelse maps:get(pin, Opts, false),
                            _ = Keep orelse barrel_design_cursor:release(Id),
                            {ok, Rows, with_tokens(Entry, Meta, Id, Ctx, Opts)};
                        {error, _} = Error ->
                            Error
                    catch
                        error:badarg -> {error, stale_cursor}
                    end;
                _ ->
                    {error, stale_cursor}
            end;
        {ok, _} ->
            {error, invalid_continuation};
        {error, _} = Error ->
            Error
    end.

%% One page under Snap. Gen is the cursor's generation, or `any' for a
%% first page, which takes the current one.
page(#{vid := Vid, store := Store, instance := Inst}, Snap, Gen, Resume, Opts) ->
    case barrel_design_index:read_state(Store, Vid, Snap) of
        {ok, #{current := #{complete := true, gen := G, def := Def, checkpoint := Cp}}}
          when Gen =:= any; Gen =:= G ->
            Hash = shape_hash(Def, Opts),
            case maps:get(hash, Resume, Hash) of
                Hash ->
                    Position = maps:without([now, hash], Resume),
                    IOpts = (with_pushdown(Def, Opts))#{position => Position},
                    IOpts1 = case Resume of
                        #{now := Now} -> IOpts#{now => Now};
                        _ -> IOpts
                    end,
                    case barrel_design_index:query(Store, Snap, Vid, G, Def, IOpts1) of
                        {ok, Rows, IMeta} ->
                            Meta = #{generation => G, status => complete,
                                     checkpoint => #{instance_id => Inst, last_seq => Cp}},
                            {ok, Rows, Meta, progress(IMeta#{gen => G, hash => Hash})};
                        {error, _} = Error ->
                            Error
                    end;
                _ ->
                    {error, invalid_continuation}
            end;
        {ok, #{current := #{gen := _}}} when Gen =/= any ->
            {error, stale_cursor};
        {ok, #{current := #{checkpoint := Cp}}} ->
            {error, {building, #{instance_id => Inst, last_seq => Cp}}};
        not_found ->
            {error, {building, #{instance_id => Inst, last_seq => <<0:96>>}}}
    end.

%% A next position is kept only when it is ahead of where the page
%% started, so following continuations never repeats a position.
progress(#{next := Next, start := Start} = Ctx) ->
    case barrel_design_index:resume_key(Next, Start) > Start
         orelse maps:get(group, Next, undefined) =/= maps:get(group, Ctx, undefined) of
        true -> Ctx;
        false -> maps:remove(next, Ctx)
    end;
progress(Ctx) ->
    Ctx.

pin(#{worker := Worker, instance := Inst, vid := Vid}, #{gen := G}, Snap) ->
    case barrel_design_db:pin(Worker, Inst, Vid, G, Snap) of
        {ok, Id} -> {ok, Id};
        {error, _} -> {error, unavailable}
    end.

with_tokens(Entry, Meta, Id, #{start := Start, group := Group} = Ctx, Opts) ->
    M1 = case Ctx of
        #{next := Next} -> Meta#{continuation => token(Entry, Id, Ctx, Next)};
        _ -> Meta
    end,
    case maps:get(pin, Opts, false) of
        true -> M1#{page_start => token(Entry, Id, Ctx, #{start => Start, group => Group})};
        false -> M1
    end.

token(#{instance := Inst, design := D, view := V}, Id, #{gen := G, hash := Hash, now := Now}, Pos) ->
    barrel_design_token:encode(#{<<"i">> => Inst, <<"d">> => D, <<"w">> => V, <<"c">> => Id,
                                 <<"g">> => G, <<"h">> => {bytes, Hash}, <<"n">> => Now,
                                 <<"p">> => position_fields(Pos)}).

position_fields(Pos) ->
    P = case Pos of
        #{start := K} -> #{<<"s">> => {bytes, K}};
        #{after_key := K} -> #{<<"a">> => {bytes, K}}
    end,
    case maps:get(group, Pos, undefined) of
        undefined -> P;
        {GKey, {Tag, N}} -> P#{<<"r">> => [bytesify(GKey), atom_to_binary(Tag), N]}
    end.

position(P) ->
    Base = case P of
        #{<<"s">> := K} -> #{start => K};
        #{<<"a">> := K} -> #{after_key => K};
        _ -> #{}
    end,
    case P of
        #{<<"r">> := [GKey, Tag, N]} when Tag =:= <<"sum">>; Tag =:= <<"count">> ->
            Base#{group => {GKey, {binary_to_existing_atom(Tag), N}}};
        _ -> Base
    end.

%% Strings of a carried group key go as byte strings: a text value need
%% not be valid UTF-8, and both decode to the same binary.
bytesify(B) when is_binary(B) -> {bytes, B};
bytesify(L) when is_list(L) -> [bytesify(E) || E <- L];
bytesify(Other) -> Other.

%% The options that select or shape rows, with the view's defaults: a
%% token resumes only the read it came from. Timing and budget options
%% (deadline, timeout_ms, freshness, max_scan, limit, pin) stay out.
shape_hash(#{reduce := R}, Opts) ->
    Reduce = maps:get(reduce, Opts, R =/= none),
    Shape = #{reduce => Reduce,
              group_level => case Reduce of
                                 true -> maps:get(group_level, Opts, 0);
                                 false -> none
                             end,
              inclusive_end => maps:get(inclusive_end, Opts, true),
              select => maps:with([key, start_key, end_key, key_prefix, where], Opts)},
    binary:part(crypto:hash(sha256, term_to_binary(Shape, [deterministic])), 0, 16).

%% @doc Release a cursor before its time-to-live: the read it served is
%% over. A token already expired or released is fine.
-spec release_cursor(binary(), binary()) -> ok.
release_cursor(_Db, Token) ->
    case barrel_design_token:decode(Token) of
        {ok, #{<<"c">> := Id}} -> barrel_design_cursor:release(Id);
        _ -> ok
    end.

%% BQL conditions (from the `view' source) narrow the scan.
with_pushdown(#{key := KeySpec, reduce := R}, #{where := Where} = Opts) ->
    Mode = case maps:get(reduce, Opts, R =/= none) of
        true -> {reduce, maps:get(group_level, Opts, 0)};
        false -> map
    end,
    case barrel_design_pushdown:bounds(KeySpec, Where, Mode) of
        none -> maps:remove(where, Opts);
        Bounds -> (maps:remove(where, Opts))#{bounds => Bounds}
    end;
with_pushdown(_Def, Opts) ->
    Opts.

%% @doc Catch up with the database's last write as of this call; see
%% refresh/3.
-spec refresh(binary(), view_ref()) -> {ok, checkpoint()} | {error, term()}.
refresh(Db, View) ->
    refresh(Db, View, #{}).

%% @doc Catch up with the database's last write as of this call. The
%% target is captured once, so later writes cannot move it; concurrent
%% refreshes share the indexer's batches. Returns the checkpoint reached
%% (it may include later writes) or, after `timeout_ms' (default 1000),
%% `{error, {timeout, Reached}}' while indexing continues. A view
%% already current answers at once without running any map.
-spec refresh(binary(), view_ref(), map()) -> {ok, checkpoint()} | {error, term()}.
refresh(Db, {Design, View}, Opts) ->
    case authorize(Db, Opts) of
        ok ->
            case view_entry(Db, Design, View) of
                {ok, #{pid := Pid}} -> barrel_design_view:refresh(Pid, deadline(Opts));
                {error, _} = Error -> Error
            end;
        {error, _} = Error -> Error
    end.

%% @doc Build the view again from every document into a new generation;
%% the current one serves reads until the new one has caught up.
-spec rebuild(binary(), view_ref()) -> {ok, non_neg_integer()} | {error, term()}.
rebuild(Db, {Design, View}) ->
    case view_entry(Db, Design, View) of
        {ok, #{pid := Pid}} -> barrel_design_view:rebuild(Pid);
        {error, _} = Error -> Error
    end.

%% @doc Generation, build status, checkpoint, error count and the
%% node's guest-call counters for a view.
-spec status(binary(), view_ref()) -> {ok, map()} | {error, term()}.
status(Db, {Design, View}) ->
    case view_entry(Db, Design, View) of
        {ok, #{pid := Pid, store := Store}} ->
            S = barrel_design_view:status(Pid),
            {ok, S#{guest => barrel_design_stats:get(),
                    modules => maps:get(resident, barrel_design_modules:info()),
                    store_bytes => barrel_design_store:bytes(Store)}};
        {error, _} = Error -> Error
    end.

view_entry(Db, Design, View) ->
    case attached(Db) of
        {ok, #{views := Views, store := Store, instance := Inst, pid := Worker}} ->
            case maps:find({Design, View}, Views) of
                {ok, #{pid := Pid, vid := Vid}} ->
                    {ok, #{pid => Pid, vid => Vid, store => Store, instance => Inst,
                           design => Design, view => View, worker => Worker}};
                error -> {error, {unknown_view, Design, View}}
            end;
        {error, not_found} ->
            {error, {unknown_view, Design, View}}
    end.

%% A database restored or branched with designs in its catalog has no
%% indexers until something asks for it: attach it on first use.
attached(Db) ->
    case barrel_design_dbs:lookup(Db) of
        {ok, _} = Found -> Found;
        {error, not_found} ->
            case {barrel_docdb:db_pid(Db), barrel_design_catalog:designs(Db)} of
                {{ok, _}, {ok, Designs}} when map_size(Designs) > 0 ->
                    {ok, Pid} = barrel_design_dbs:ensure(Db, restore),
                    _ = barrel_design_db:list(Pid),
                    barrel_design_dbs:lookup(Db);
                _ ->
                    {error, not_found}
            end
    end.

deadline(Opts) ->
    Timeout = case maps:get(timeout_ms, Opts, ?DEFAULT_TIMEOUT) of
        T when is_integer(T), T >= 0 -> T;
        _ -> ?DEFAULT_TIMEOUT
    end,
    erlang:monotonic_time(millisecond) + Timeout.

%%====================================================================
%% Preview
%%====================================================================

%% @doc Run a view definition over sample documents without installing
%% anything. Source is `{wat, Text}' or `{wasm, Bytes}', checked as
%% install/3 checks it but never loaded into the node's module cache. The
%% view is a manifest view whose `map' omits `module'. Returns, per
%% document, its rows, its error or that the selector skipped it.
-spec preview({wat, binary() | string()} | {wasm, binary()}, map(), [map()]) ->
    {ok, [map()]} | {error, term()}.
preview(Source, View, Docs) ->
    preview(Source, View, Docs, #{}).

%% @doc preview/3 with options: `timeout_ms' (default 5000) bounds the
%% wait for a guest slot, which previews share with indexing and reads.
-spec preview({wat, binary() | string()} | {wasm, binary()}, map(), [map()], map()) ->
    {ok, [map()]} | {error, term()}.
preview(Source, View, Docs, Opts) when is_map(View), is_list(Docs), is_map(Opts) ->
    case preview_module(Source) of
        {ok, Module, Digest} ->
            Map = maps:get(map, View, maps:get(<<"map">>, View, #{})),
            Design = #{name => <<"preview">>, version => 1,
                       views => #{<<"preview">> =>
                                      maps:remove(<<"map">>, View#{map => Map#{module => Digest}})}},
            case barrel_design_manifest:normalize(Design) of
                {ok, #{views := #{<<"preview">> := V}}} ->
                    preview_run(Module, V, Docs, deadline(Opts#{timeout_ms => maps:get(timeout_ms, Opts, 5000)}));
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end.

%% The same bytes install/3 would store, compiled without the cache.
preview_module(Source) ->
    case module(Source) of
        {ok, Digest, Bytes} ->
            case wasm:compile(Bytes) of
                {ok, Module} -> {ok, Module, Digest};
                {error, E} -> {error, {invalid_module, wasm, E}}
            end;
        {error, _} = Error ->
            Error
    end.

preview_run(Module, #{map := #{export := Export} = Map, limits := Limits} = View, Docs, Deadline) ->
    case barrel_design_module:check(Module, preview, #{export => Export,
                                                       max_memory_pages => maps:get(max_memory_pages, Limits)}) of
        {ok, _} ->
            {ok, Sel} = barrel_design_manifest:selector(maps:get(select, View)),
            Spec = guest_spec(View),
            Selected = [D || D <- Docs, barrel_design_manifest:selected(Sel, D)],
            _ = Map,
            case barrel_design_slots:with(?PREVIEW, Deadline, fun(Slot) ->
                     barrel_design_guest:run(Module, Spec, Selected, #{slot => Slot})
                 end) of
                {error, timeout} ->
                    {error, timeout};
                Mapped ->
                    Results = maps:from_list(lists:zip([id(D) || D <- Selected], Mapped)),
                    {ok, [preview_row(id(D), maps:find(id(D), Results)) || D <- Docs]}
            end;
        {error, _} = Error ->
            Error
    end.

preview_row(Id, error) -> #{id => Id, selected => false};
preview_row(Id, {ok, {ok, Rows}}) ->
    #{id => Id, selected => true, rows => [#{key => K, value => V} || {K, V} <- Rows]};
preview_row(Id, {ok, {error, Why}}) -> #{id => Id, selected => true, error => Why}.

id(#{<<"id">> := Id}) -> Id;
id(_) -> undefined.

%% @private The runner's view of a normalized Wasm view.
guest_spec(#{map := #{export := Export, fields := Fields}, key := Key, value := Value,
             limits := Limits}) ->
    #{export => Export, fields => Fields, key => Key, value => Value, limits => Limits}.
