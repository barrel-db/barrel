%% @doc Versioned designs with automatically maintained views.
%%
%% A design packages named views for a database. Each view selects
%% documents with a BQL predicate and builds ordered key/value rows,
%% either with a native projection or with a Wasm map run under fresh
%% state, finite fuel, a deadline and memory limits.
-module(barrel_design).

-export([install/3, install/4, uninstall/2, uninstall/3, list/1, module/1]).
-export([reconcile/1, published/1]).
-export([query/3, release_cursor/2, refresh/2, refresh/3, rebuild/2, status/2]).
-export([view_limits/2]).
-export([preview/3, preview/4]).

-define(DEFAULT_TIMEOUT, 1000).
-define(DEFAULT_READ_TIMEOUT, 5000).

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
%%
%% Inputs are bounded before any of them is encoded or hashed: at most
%% 16 modules, each WAT text or binary at most 4 MiB, 16 MiB in all, and
%% a manifest of at most 256 KiB (`{error, {input_too_large, What, Size,
%% Max}}').
-spec install(binary(), map(), #{binary() => binary() | {wat, binary()} | {wasm, binary()}}) ->
    {ok, map()} | {error, term()}.
install(Db, Design, Modules0) when is_binary(Db), is_map(Design), is_map(Modules0) ->
    case check_inputs(Design, Modules0) of
        ok ->
            case module_bytes(Modules0) of
                {ok, Modules} ->
                    with_worker(Db, fun(Pid) -> barrel_design_db:install(Pid, Design, Modules) end, 3);
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

-define(MAX_INSTALL_MODULES, 16).
-define(MAX_SOURCE_BYTES, 4194304).
-define(MAX_INSTALL_BYTES, 16777216).
-define(MAX_MANIFEST_BYTES, 262144).

%% Sizes only: nothing is parsed, encoded or hashed here.
check_inputs(Design, Modules) ->
    Sizes = [source_size(Src) || Src <- maps:values(Modules)],
    Manifest = erlang:external_size(Design),
    if
        map_size(Modules) > ?MAX_INSTALL_MODULES ->
            {error, {input_too_large, modules, map_size(Modules), ?MAX_INSTALL_MODULES}};
        Manifest > ?MAX_MANIFEST_BYTES ->
            {error, {input_too_large, manifest, Manifest, ?MAX_MANIFEST_BYTES}};
        true ->
            case [S || S <- Sizes, S > ?MAX_SOURCE_BYTES] of
                [Big | _] -> {error, {input_too_large, module, Big, ?MAX_SOURCE_BYTES}};
                [] ->
                    case lists:sum(Sizes) of
                        Total when Total > ?MAX_INSTALL_BYTES ->
                            {error, {input_too_large, modules_total, Total, ?MAX_INSTALL_BYTES}};
                        _ -> ok
                    end
            end
    end.

source_size({wat, Text}) when is_binary(Text) -> byte_size(Text);
source_size({wat, Text}) when is_list(Text) -> iolist_size(Text);
source_size({wasm, Bytes}) when is_binary(Bytes) -> byte_size(Bytes);
source_size(Bytes) when is_binary(Bytes) -> byte_size(Bytes);
source_size(_) -> 0.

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

%% @doc install/3, or with `#{publish => true}' a signed publication:
%% the design is validated as install/3 would, signed with this node's
%% `publisher' key when `may_sign' allows its name for this database,
%% and written as a replicated statement with its modules attached.
%% Receivers whose policy trusts the key install it from there; this
%% node does too. Succeeds once this node's reconcile reports the
%% statement accepted. A retry signs the same payload to the same
%% document and completes whatever a failed attempt left undone.
-spec install(binary(), map(), map(), map()) -> {ok, map()} | {error, term()}.
install(Db, Design, Modules, #{publish := true}) ->
    publish(Db, Design, Modules);
install(Db, Design, Modules, _Opts) ->
    install(Db, Design, Modules).

publish(Db, Design0, Modules0) ->
    maybe
        ok ?= check_inputs(Design0, Modules0),
        {ok, Modules} ?= module_bytes(Modules0),
        {ok, Pid} ?= barrel_design_dbs:ensure(Db, install),
        {ok, #{name := Name, version := Version} = Design} ?=
            barrel_design_db:validate(Pid, Design0, Modules),
        ok ?= publishable(Version),
        {ok, KeyId, Priv} ?= publisher_for(Db, Name),
        Mods = barrel_design_manifest:modules(Design),
        St = #{action => publish, name => Name, version => Version, db => Db,
               manifest => barrel_design_statement:manifest_digest(Design), modules => Mods,
               key_id => KeyId},
        {ok, Bytes} ?= module_sources(Db, Mods, Modules),
        {ok, Id} ?= write_statement(Db, St, Priv, barrel_design_manifest:to_json(Design), Bytes),
        accepted(Pid, Name, Id)
    end.

publishable(V) ->
    case V =< barrel_design_statement:max_version() of
        true -> ok;
        false -> {error, {unpublishable_version, V}}
    end.

publisher_for(Db, Name) ->
    Publisher = application:get_env(barrel_design, publisher, #{}),
    case barrel_design_publish:signing_key() of
        {ok, KeyId, Priv} ->
            case barrel_design_publish:may_sign(Db, Name, Publisher) of
                true -> {ok, KeyId, Priv};
                false -> {error, not_allowed_to_publish}
            end;
        none ->
            {error, not_allowed_to_publish}
    end.

%% The bytes of each module the statement carries: given now, or stored.
module_sources(Db, Mods, Given) ->
    lists:foldl(fun(D, {ok, Acc}) ->
                        case maps:find(D, Given) of
                            {ok, B} -> {ok, Acc#{D => B}};
                            error ->
                                case barrel_design_catalog:module_bytes(Db, D) of
                                    {ok, B} -> {ok, Acc#{D => B}};
                                    {error, _} ->
                                        {error, {missing_module, binary:encode_hex(D, lowercase)}}
                                end
                        end;
                   (_, Error) -> Error
                end, {ok, #{}}, Mods).

%% The statement document, written once: an existing document with the
%% same signed body is left as it is, one with another body is an edit
%% this node refuses to cover. Each missing attachment is added.
write_statement(Db, St, Priv, ManifestBody, Bytes) ->
    Doc = barrel_design_statement:document(St, barrel_design_statement:sign(
                                                   barrel_design_statement:payload(St), Priv),
                                           ManifestBody),
    Id = maps:get(<<"id">>, Doc),
    Written = case barrel_docdb:get_doc(Db, Id) of
        {ok, Existing} ->
            case maps:without([<<"_rev">>, <<"_attachments">>], Existing)
                 =:= maps:without([<<"_rev">>], Doc) of
                true -> ok;
                false -> {error, {statement_edited, Id}}
            end;
        {error, not_found} ->
            case barrel_docdb:put_doc(Db, Doc) of
                {ok, _} -> ok;
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end,
    case Written of
        ok -> attach_modules(Db, Id, Bytes);
        {error, _} = E -> E
    end.

attach_modules(Db, Id, Bytes) ->
    Result = maps:fold(fun(D, B, ok) ->
                               Name = barrel_design_statement:attachment_name(D),
                               case barrel_docdb:get_attachment_info(Db, Id, Name) of
                                   {ok, #{digest := Name}} -> ok;
                                   _ ->
                                       case barrel_docdb:put_attachment(
                                                Db, Id, Name, B,
                                                #{expected_digest => Name, sync => true}) of
                                           {ok, _} -> ok;
                                           {error, _} = Error -> Error
                                       end
                               end;
                          (_, _, Error) -> Error
                       end, ok, Bytes),
    case Result of
        ok -> {ok, Id};
        {error, _} = E -> E
    end.

accepted(Pid, Name, Id) ->
    case barrel_design_db:reconcile(Pid) of
        {ok, #{Name := #{statements := Sts} = Entry}} ->
            case [St || #{id := I, state := St} <- Sts, I =:= Id] of
                [accepted] -> {ok, #{statement => Id, state => maps:get(state, Entry)}};
                [State | _] -> {error, {not_accepted, Id, State}};
                [] -> {error, {not_accepted, Id, missing}}
            end;
        {ok, _} -> {error, {not_accepted, Id, missing}};
        {error, _} = Error -> Error
    end.

%% @doc uninstall/2, or with `#{withdraw => true}' a signed withdrawal of
%% the published version this node runs, written like a publication;
%% it succeeds once this node's record shows it withdrawn.
-spec uninstall(binary(), binary(), map()) -> ok | {error, term()}.
uninstall(Db, Name, #{withdraw := true}) ->
    maybe
        {ok, #{mark := #{version := V, action := publish}}} ?= published_record(Db, Name),
        {ok, KeyId, Priv} ?= publisher_for(Db, Name),
        St = #{action => withdraw, name => Name, version => V, db => Db, manifest => null,
               modules => [], key_id => KeyId},
        {ok, Pid} ?= barrel_design_dbs:ensure(Db, install),
        {ok, Id} ?= write_statement(Db, St, Priv, none, #{}),
        case barrel_design_db:reconcile(Pid) of
            {ok, #{Name := #{state := withdrawn}}} -> ok;
            {ok, #{Name := #{state := State}}} -> {error, {not_withdrawn, Id, State}};
            {ok, _} -> {error, {not_withdrawn, Id, missing}};
            {error, _} = Error -> Error
        end
    end;
uninstall(Db, Name, _Opts) ->
    uninstall(Db, Name).

published_record(Db, Name) ->
    case barrel_design_catalog:record(Db, Name) of
        {ok, #{origin := published, mark := #{action := publish}}} = Ok -> Ok;
        {ok, _} -> {error, not_published};
        not_found -> {error, not_found}
    end.

%% @doc Apply the database's publication statements now, as the
%% database's process does when one arrives, and report every name:
%% its `state' (`active', `withdrawn', `version_conflict',
%% `refused_by_policy', `waiting_for_modules', `local_install'), its
%% `origin', accepted `mark' and `provenance', and each statement's state.
-spec reconcile(binary()) -> {ok, map()} | {error, term()}.
reconcile(Db) ->
    case attached(Db) of
        {ok, #{pid := Pid}} -> barrel_design_db:reconcile(Pid);
        {error, not_found} ->
            case barrel_design_catalog:has_statements(Db) of
                true ->
                    {ok, Pid} = barrel_design_dbs:ensure(Db, restore),
                    barrel_design_db:reconcile(Pid);
                false ->
                    {ok, #{}}
            end
    end.

%% @doc The publication report of reconcile/1.
-spec published(binary()) -> {ok, map()} | {error, term()}.
published(Db) ->
    reconcile(Db).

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
query(Db, {Design, View}, Opts0) when is_binary(Db), is_map(Opts0) ->
    case authorize(Db, Opts0) of
        ok ->
            case view_entry(Db, Design, View) of
                {ok, Entry} ->
                    %% one deadline for this call: the freshness wait, slot
                    %% waits, the scan and every guest call
                    Opts = Opts0#{deadline => request_deadline(Entry, Opts0)},
                    revoked(read(Entry, Opts), Entry, Opts0);
                {error, {unknown_view, _, _}} when is_map_key(continuation, Opts0) ->
                    %% the view the cursor read is no longer served
                    {error, stale_cursor};
                {error, _} = Error -> Error
            end;
        {error, _} = Error -> Error
    end.

%% A read whose design was deactivated while it ran answers what a new
%% call would: the view is unknown, or the cursor stale.
revoked({error, Why} = Result, #{design := D, view := V}, Opts) ->
    case is_revoked(Why) of
        true ->
            case maps:is_key(continuation, Opts) of
                true -> {error, stale_cursor};
                false -> {error, {unknown_view, D, V}}
            end;
        false ->
            Result
    end;
revoked(Result, _Entry, _Opts) ->
    Result.

%% A reducer call refused or stopped by the deactivation, however deep
%% the reduce steps wrapped it.
is_revoked(revoked) -> true;
is_revoked({reduce_failed, _, Why}) -> is_revoked(Why);
is_revoked(_) -> false.

read(Entry, #{continuation := Token} = Opts) ->
    %% the cursor's snapshot fixes what the read sees
    resume(Entry, Token, Opts);
read(#{pid := Pid} = Entry, Opts) ->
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
        {error, {timeout, Reached}} ->
            %% the checkpoint the view reached, or `building'
            {error, {timeout, #{reached => Reached}}};
        {error, timeout} ->
            %% the indexer did not answer before the deadline
            {error, {timeout, #{}}};
        {error, _} = Error ->
            Error
    end.

%% `deadline' (monotonic milliseconds) or `timeout_ms' from the caller,
%% else the view's `read_timeout_ms'. A continuation carries none: each
%% call resuming one has its own.
request_deadline(_Entry, #{deadline := D}) when is_integer(D) -> D;
request_deadline(_Entry, #{timeout_ms := T}) when is_integer(T), T >= 0 ->
    erlang:monotonic_time(millisecond) + T;
request_deadline(#{def := #{limits := #{read_timeout_ms := T}}}, _Opts) ->
    erlang:monotonic_time(millisecond) + T;
request_deadline(_Entry, _Opts) ->
    erlang:monotonic_time(millisecond) + ?DEFAULT_READ_TIMEOUT.

authorize(Db, #{authorize := Fun}) when is_function(Fun, 1) ->
    case Fun(Db) of
        ok -> ok;
        {error, _} = Error -> Error;
        Other -> {error, {unauthorized, Other}}
    end;
authorize(_Db, _Opts) ->
    ok.

freshness(Pid, #{freshness := {wait_for, Target}, deadline := Deadline}) ->
    case barrel_design_view:wait_for(Pid, Target, Deadline) of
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
            case first_scan(Entry, Snap, Opts) of
                {ok, Rows, Meta, Ctx} ->
                    case maps:is_key(next, Ctx) orelse maps:get(pin, Opts, false) of
                        true ->
                            case pin(Entry, Ctx, Snap) of
                                {ok, Id} -> answer(Rows, with_tokens(Entry, Meta, Id, Ctx, Opts), Ctx);
                                {error, _} = Error -> barrel_design_store:release(Snap), Error
                            end;
                        false ->
                            barrel_design_store:release(Snap),
                            answer(Rows, Meta, Ctx)
                    end;
                {error, _} = Error ->
                    barrel_design_store:release(Snap),
                    Error
            end;
        {error, _} = Error -> Error
    catch
        error:badarg -> {error, unavailable}
    end.

%% The store can close under a read (the database closed, the design
%% was deactivated, its process restarted): the read answers, it does
%% not crash.
first_scan(Entry, Snap, Opts) ->
    try page(Entry, Snap, any, #{}, Opts)
    catch
        error:badarg -> {error, unavailable}
    end.

resume(#{instance := Inst, design := D, view := V, vid := Vid} = Entry, Token, Opts) ->
    case barrel_design_token:decode(Token) of
        {ok, #{<<"i">> := Inst, <<"d">> := D, <<"w">> := V, <<"c">> := Id, <<"g">> := G,
               <<"h">> := Hash, <<"n">> := Now, <<"p">> := P}} ->
            case barrel_design_cursor:lookup(Id) of
                {ok, #{vid := Vid, instance := Inst, gen := G, snap := Snap, activation := Act}}
                  when Act =:= map_get(activation, Entry) ->
                    try page(Entry, Snap, G, (position(P))#{now => Now, hash => Hash}, Opts) of
                        {ok, Rows, Meta, Ctx} ->
                            %% a read cut without progress may be retried with
                            %% the same token: its cursor stays
                            Keep = maps:is_key(next, Ctx) orelse maps:get(pin, Opts, false)
                                orelse maps:get(timeout, Ctx, false),
                            _ = Keep orelse barrel_design_cursor:release(Id),
                            answer(Rows, with_tokens(Entry, Meta, Id, Ctx, Opts), Ctx);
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

%% A page cut by the deadline answers `{error, {timeout, ...}}' with the
%% rows it finished and, when it moved, a continuation for the rest.
answer(Rows, Meta, #{timeout := true} = Ctx) ->
    T0 = maps:merge(#{reached => maps:get(checkpoint, Meta), rows => Rows},
                    maps:with([continuation, page_start], Meta)),
    T = case Ctx of
        #{open_group := GKey} when not is_map_key(continuation, Meta) -> T0#{group => GKey};
        _ -> T0
    end,
    {error, {timeout, T}};
answer(Rows, Meta, _Ctx) ->
    {ok, Rows, Meta}.

%% One page under Snap. Gen is the cursor's generation, or `any' for a
%% first page, which takes the current one.
page(#{vid := Vid, store := Store, instance := Inst} = Entry, Snap, Gen, Resume, Opts) ->
    case barrel_design_index:read_state(Store, Vid, Snap) of
        {ok, #{current := #{complete := true, gen := G, def := Def, checkpoint := Cp}}}
          when Gen =:= any; Gen =:= G ->
            Hash = shape_hash(Def, Opts),
            Meta = #{generation => G, status => complete,
                     checkpoint => #{instance_id => Inst, last_seq => Cp}},
            case maps:get(hash, Resume, Hash) of
                Hash ->
                    Position = maps:without([now, hash], Resume),
                    IOpts = (with_pushdown(Def, Opts))#{position => Position},
                    IOpts1 = case Resume of
                        #{now := Now} -> IOpts#{now => Now};
                        _ -> IOpts
                    end,
                    Read = fun(IOpts2) -> barrel_design_index:query(Store, Snap, Vid, G, Def, IOpts2) end,
                    case with_reducer(Entry, Def, IOpts1, Read) of
                        {ok, Rows, IMeta} ->
                            {ok, Rows, Meta, progress(IMeta#{gen => G, hash => Hash,
                                                             modules => barrel_design_manifest:view_modules(Def)})};
                        {error, {timeout, slot}} ->
                            {error, {timeout, #{reached => maps:get(checkpoint, Meta), rows => []}}};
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

%% A grouped read of a view with a Wasm reducer runs its guest calls under
%% one slot of the node's budget, taken before the request's deadline,
%% with the generation's reducer module loaded for the page.
with_reducer(#{db := Db, design := Design} = Entry, #{reduce := #{module := D, export := E,
                                                                   value := VSpec},
                                                       limits := L} = Def, Opts, Read) ->
    case barrel_design_index:reduce_mode(Def, Opts) of
        {true, _, _} ->
            Deadline = maps:get(deadline, Opts, infinity),
            case reducer_module(Db, D) of
                {ok, H} ->
                    try
                        Tag = case maps:get(activation, Entry, none) of
                            none -> none;
                            A -> {Design, A}
                        end,
                        case barrel_design_slots:acquire(Db, Deadline, Tag) of
                            {ok, Slot} ->
                                try Read(Opts#{reducer => reducer(H, D, E, VSpec, L, Slot, Deadline)})
                                after barrel_design_slots:release(Slot)
                                end;
                            {error, timeout} ->
                                {error, {timeout, slot}};
                            {error, revoked} = Revoked ->
                                Revoked
                        end
                    after
                        barrel_design_modules:release(D)
                    end;
                {error, _} = Error ->
                    Error
            end;
        _ ->
            Read(Opts)
    end;
with_reducer(_Entry, _Def, Opts, Read) ->
    Read(Opts).

reducer_module(Db, D) ->
    case barrel_design_modules:acquire_loaded(D) of
        {ok, _} = Ok -> Ok;
        {error, not_loaded} ->
            case barrel_design_catalog:module_bytes(Db, D) of
                {ok, Bytes} -> barrel_design_modules:acquire(D, Bytes);
                {error, _} -> {error, {missing_module, binary:encode_hex(D, lowercase)}}
            end
    end.

reducer(H, D, Export, VSpec, #{max_reduce_values := F, max_reduce_bytes := RB,
                               max_value_bytes := VB} = Limits, Slot, Deadline) ->
    Spec = #{export => Export, value => VSpec, limits => Limits},
    Call = fun(Batch, Rereduce) ->
        Opts = #{slot => Slot, deadline => Deadline},
        Result = case barrel_design_guest:reduce(H, Spec, Batch, Rereduce, Opts) of
            {error, module_not_loaded} ->
                %% the engine lost it: load it again from our bytes
                {ok, H1} = barrel_design_modules:reload(D),
                barrel_design_guest:reduce(H1, Spec, Batch, Rereduce, Opts);
            Other ->
                Other
        end,
        case Result of
            {error, timeout} ->
                case Deadline =/= infinity andalso erlang:monotonic_time(millisecond) >= Deadline of
                    true -> {error, deadline};
                    false -> {error, timeout}
                end;
            _ ->
                Result
        end
    end,
    #{call => Call, values => F, bytes => RB, value_bytes => VB}.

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

pin(#{worker := Worker, instance := Inst, vid := Vid} = Entry, #{gen := G, modules := Mods},
    Snap) ->
    case barrel_design_cursor:pin(Worker, Inst, Vid, G, Snap, Mods,
                                  maps:get(activation, Entry, none)) of
        {ok, Id} -> {ok, Id};
        {error, revoked} -> {error, revoked};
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
        {GKey, {Tag, N}} -> P#{<<"r">> => [bytesify(GKey), atom_to_binary(Tag), bytesify(N)]}
    end.

position(P) ->
    Base = case P of
        #{<<"s">> := K} -> #{start => K};
        #{<<"a">> := K} -> #{after_key => K};
        _ -> #{}
    end,
    case P of
        #{<<"r">> := [GKey, Tag, N]}
          when Tag =:= <<"sum">>; Tag =:= <<"count">>; Tag =:= <<"partial">> ->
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

%% @private The limits of an installed view.
-spec view_limits(binary(), view_ref()) -> {ok, map()} | {error, term()}.
view_limits(Db, {Design, View}) ->
    case view_entry(Db, Design, View) of
        {ok, #{def := #{limits := L}}} -> {ok, L};
        {ok, _} -> {error, not_found};
        {error, _} = Error -> Error
    end.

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
%% `{error, {timeout, Reached}}' while indexing continues: the checkpoint
%% reached, `building', or `unknown' when the indexer did not answer. A
%% view already current answers at once without running any map.
-spec refresh(binary(), view_ref(), map()) -> {ok, checkpoint()} | {error, term()}.
refresh(Db, {Design, View}, Opts) ->
    case authorize(Db, Opts) of
        ok ->
            case view_entry(Db, Design, View) of
                {ok, #{pid := Pid}} ->
                    case barrel_design_view:refresh(Pid, deadline(Opts)) of
                        {error, timeout} -> {error, {timeout, unknown}};
                        Other -> Other
                    end;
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
        {ok, #{views := Views, store := Store, instance := Inst, pid := Worker} = Published} ->
            case maps:find({Design, View}, Views) of
                {ok, #{pid := Pid, vid := Vid}} ->
                    Def = case Published of
                        #{designs := #{Design := #{views := #{View := D}}}} -> D;
                        _ -> #{}
                    end,
                    Act = maps:get(Design, maps:get(activations, Published, #{}), none),
                    {ok, #{pid => Pid, vid => Vid, store => Store, instance => Inst,
                           design => Design, view => View, worker => Worker, db => Db,
                           def => Def, activation => Act}};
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
%% anything. Source is `{wat, Text}' or `{wasm, Bytes}', used as the
%% view's map module (its `map' omits `module'). Returns, per document,
%% its rows, its error or that the selector skipped it. See preview/4.
-spec preview({wat, binary() | string()} | {wasm, binary()} | map(), map(), [map()]) ->
    {ok, [map()]} | {error, term()}.
preview(Source, View, Docs) when is_tuple(Source) ->
    case shorthand(Source, View) of
        {ok, View1, Modules} ->
            case preview(View1, Modules, Docs, #{}) of
                {ok, #{docs := Out}} -> {ok, Out};
                {error, _} = Error -> Error
            end;
        {error, _} = Error -> Error
    end;
preview(View, Modules, Docs) when is_map(View) ->
    case preview(View, Modules, Docs, #{}) of
        {ok, #{docs := Out}} -> {ok, Out};
        {error, _} = Error -> Error
    end.

%% @doc Preview any view as install/3 would run it: a native map, or a
%% Wasm map, with a built-in or a Wasm reducer in the same or another
%% module. `Modules' is install/3's `#{Digest => Bytes | {wat, Text}}'
%% (or a `{wat, _} | {wasm, _}' source for the map, as in preview/3).
%% Inputs, the manifest and each module in its role are checked as at
%% install; nothing is stored or loaded into the node's module cache.
%%
%% At most `max_preview_docs' documents (default 1000). Maps run in the
%% indexer's batches, and every batch and reducer call takes a slot of
%% the node's guest budget before the deadline: `timeout_ms' (default
%% the view's `read_timeout_ms').
%%
%% Returns `#{docs => PerDocument, groups => Groups}', the groups at
%% `group_level' (default `exact'). A Wasm reducer's groups are computed
%% under leaf batches of 1, 7 and `max_reduce_values' values and rereduce
%% fan-ins of 2 and `max_reduce_values'; different results answer
%% `{error, {inconsistent_reduce, Group, Results}}'. This catches a
%% reducer that depends on batch boundaries or on how partials combine.
%% It does not, and need not, catch one that depends on value order:
%% values always reach a reducer in index order.
-spec preview(map() | tuple(), map(), [map()], map()) -> {ok, map()} | {error, term()}.
preview(Source, View, Docs, Opts) when is_tuple(Source) ->
    case shorthand(Source, View) of
        {ok, View1, Modules} -> preview(View1, Modules, Docs, Opts);
        {error, _} = Error -> Error
    end;
preview(View, Modules0, Docs, Opts) when is_map(View), is_map(Modules0), is_list(Docs), is_map(Opts) ->
    MaxDocs = application:get_env(barrel_design, max_preview_docs, 1000),
    case length(Docs) > MaxDocs of
        true -> {error, {too_many_docs, length(Docs), MaxDocs}};
        false ->
            case check_inputs(View, Modules0) of
                ok -> preview_checked(View, Modules0, Docs, Opts);
                {error, _} = Error -> Error
            end
    end.

shorthand(Source, View) ->
    case module(Source) of
        {ok, Digest, Bytes} ->
            Map = maps:get(map, View, maps:get(<<"map">>, View, #{})),
            {ok, (maps:remove(<<"map">>, View))#{map => Map#{module => Digest}}, #{Digest => Bytes}};
        {error, _} = Error ->
            Error
    end.

preview_checked(View0, Modules0, Docs, Opts) ->
    maybe
        {ok, Modules} ?= module_bytes(Modules0),
        {ok, #{views := #{<<"preview">> := View}}} ?=
            barrel_design_manifest:normalize(#{name => <<"preview">>, version => 1,
                                               views => #{<<"preview">> => View0}}),
        {ok, Compiled} ?= preview_modules(View, Modules),
        #{limits := #{read_timeout_ms := T}} = View,
        Deadline = erlang:monotonic_time(millisecond) + maps:get(timeout_ms, Opts, T),
        {ok, Sel} = barrel_design_manifest:selector(maps:get(select, View)),
        Selected = [D || D <- Docs, barrel_design_manifest:selected(Sel, D)],
        {ok, Mapped} ?= preview_map(View, Compiled, Selected, Deadline),
        Results = maps:from_list(lists:zip([id(D) || D <- Selected], Mapped)),
        PerDoc = [preview_row(id(D), maps:find(id(D), Results)) || D <- Docs],
        {ok, Groups} ?= preview_groups(View, Compiled, lists:zip(Selected, Mapped),
                                       maps:get(group_level, Opts, exact), Deadline),
        {ok, #{docs => PerDoc, groups => Groups}}
    end.

%% Each module the view runs, checked against its digest and its role,
%% then compiled outside the node's cache.
preview_modules(#{map := Map, reduce := Reduce, limits := L}, Modules) ->
    Uses = [{D, E, map} || #{module := D, export := E} <- [Map]]
        ++ [{D, E, reduce} || #{module := D, export := E} <- [Reduce]],
    lists:foldl(fun({D, E, Role}, {ok, Acc}) ->
                        case maps:find(D, Modules) of
                            {ok, Bytes} ->
                                case barrel_design_module:check_bytes(
                                         Bytes, D, #{export => E, role => Role,
                                                     max_memory_pages => maps:get(max_memory_pages, L)}) of
                                    {ok, _} ->
                                        {ok, M} = wasm:compile(Bytes),
                                        {ok, Acc#{D => M}};
                                    {error, _} = Error -> Error
                                end;
                            error ->
                                {error, {missing_module, binary:encode_hex(D, lowercase)}}
                        end;
                   (_, Error) -> Error
                end, {ok, #{}}, Uses).

preview_map(#{map := native} = View, _Compiled, Docs, _Deadline) ->
    {ok, [barrel_design_native:map(View, D) || D <- Docs]};
preview_map(#{map := #{module := D}} = View, Compiled, Docs, Deadline) ->
    Batch = application:get_env(barrel_design, batch_size, 64),
    Spec = guest_spec(View),
    Module = maps:get(D, Compiled),
    lists:foldl(fun(Chunk, {ok, Acc}) ->
                        case barrel_design_slots:with(?PREVIEW, Deadline, fun(Slot) ->
                                 barrel_design_guest:run(Module, Spec, Chunk, #{slot => Slot})
                             end) of
                            {error, timeout} -> {error, timeout};
                            Results -> {ok, Acc ++ Results}
                        end;
                   (_, Error) -> Error
                end, {ok, []}, chunks(Docs, Batch)).

%% Groups in index order: rows sorted by key, document id and ordinal.
preview_groups(#{reduce := none}, _Compiled, _Mapped, _Level, _Deadline) ->
    {ok, []};
preview_groups(#{reduce := Reduce, limits := L}, Compiled, Mapped, Level, Deadline) ->
    Rows = lists:sort([{barrel_design_key:encode(K), barrel_design_key:encode(Id), Ord, K, V}
                       || {#{<<"id">> := Id}, {ok, Emitted}} <- Mapped,
                          {Ord, {K, V}} <- lists:enumerate(0, Emitted)]),
    Grouped = group_rows([{group_key(K, Level), V} || {_, _, _, K, V} <- Rows]),
    lists:foldl(fun({GKey, Values}, {ok, Acc}) ->
                        case preview_reduce(Reduce, L, Compiled, GKey, Values, Deadline) of
                            {ok, V} -> {ok, Acc ++ [#{key => GKey, value => V}]};
                            {error, _} = Error -> Error
                        end;
                   (_, Error) -> Error
                end, {ok, []}, Grouped).

group_key(Key, exact) -> Key;
group_key(_Key, 0) -> null;
group_key(Key, N) when is_list(Key) -> lists:sublist(Key, N);
group_key(Key, _N) -> Key.

group_rows([]) -> [];
group_rows([{G, V} | Rest]) ->
    {Same, Others} = lists:splitwith(fun({G1, _}) -> G1 =:= G end, Rest),
    [{G, [V | [V1 || {_, V1} <- Same]]} | group_rows(Others)].

preview_reduce('_count', _L, _Compiled, _G, Values, _Deadline) -> {ok, length(Values)};
preview_reduce('_sum', _L, _Compiled, _G, Values, _Deadline) ->
    {ok, lists:sum([V || V <- Values, is_integer(V)])};
preview_reduce(#{module := D, export := E, value := VSpec}, L, Compiled, GKey, Values, Deadline) ->
    #{max_reduce_values := F, max_reduce_bytes := RB} = L,
    Spec = #{export => E, value => VSpec, limits => L},
    Module = maps:get(D, Compiled),
    Call = fun(Batch, Rereduce) ->
        barrel_design_slots:with(?PREVIEW, Deadline, fun(Slot) ->
            barrel_design_guest:reduce(Module, Spec, Batch, Rereduce,
                                       #{slot => Slot, deadline => Deadline})
        end)
    end,
    Shapes = lists:usort([{min(Leaf, F), Fan} || Leaf <- [1, 7, F], Fan <- [2, F]]),
    Results = [{Shape, partitioned(Call, Values, Shape, RB)} || Shape <- Shapes],
    case [R || {_, {error, _} = R} <- Results] of
        [{error, Why} | _] -> {error, {reduce_failed, GKey, Why}};
        [] ->
            case lists:usort([V || {_, {ok, V}} <- Results]) of
                [V] -> {ok, V};
                _ -> {error, {inconsistent_reduce, GKey, [{S, V} || {S, {ok, V}} <- Results]}}
            end
    end.

%% Leaf batches of at most `Leaf' values within the byte budget, then
%% rereduce rounds of `Fan' partials (never one alone) down to one.
partitioned(Call, Values, {Leaf, Fan}, RB) ->
    case reduce_all(Call, leaf_batches(Values, Leaf, RB), false) of
        {ok, [P]} -> {ok, P};
        {ok, Partials} -> rereduce(Call, Partials, Fan, RB);
        {error, _} = Error -> Error
    end.

%% A round's last partial, when alone, waits for the next round: a
%% rereduce call always takes at least two.
rereduce(_Call, [P], _Fan, _RB) -> {ok, P};
rereduce(Call, Partials, Fan, RB) ->
    case reduce_all(Call, leaf_batches(Partials, Fan, RB), true) of
        {ok, Next} -> rereduce(Call, Next, Fan, RB);
        {error, _} = Error -> Error
    end.

reduce_all(Call, Batches, Rereduce) ->
    lists:foldl(fun([P], {ok, Acc}) when Rereduce -> {ok, Acc ++ [P]};
                   (B, {ok, Acc}) ->
                        case Call(B, Rereduce) of
                            {ok, V} -> {ok, Acc ++ [V]};
                            {error, _} = Error -> Error
                        end;
                   (_, Error) -> Error
                end, {ok, []}, Batches).

leaf_batches([], _Leaf, _RB) -> [];
leaf_batches(Values, Leaf, RB) ->
    {Batch, Rest} = take_batch(Values, Leaf, RB, 9, []),
    [Batch | leaf_batches(Rest, Leaf, RB)].

take_batch([], _Left, _RB, _Bytes, Acc) -> {lists:reverse(Acc), []};
take_batch(Rest, 0, _RB, _Bytes, Acc) -> {lists:reverse(Acc), Rest};
take_batch([V | Rest] = All, Left, RB, Bytes, Acc) ->
    B = byte_size(barrel_docdb_codec_cbor:encode_wire(V)),
    case Acc =/= [] andalso Bytes + B > RB of
        true -> {lists:reverse(Acc), All};
        false -> take_batch(Rest, Left - 1, RB, Bytes + B, [V | Acc])
    end.

chunks([], _N) -> [];
chunks(L, N) when length(L) =< N -> [L];
chunks(L, N) -> {A, B} = lists:split(N, L), [A | chunks(B, N)].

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
