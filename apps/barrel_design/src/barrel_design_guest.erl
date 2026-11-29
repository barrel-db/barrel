%% @doc Run a guest map over a batch of documents.
%%
%% A batch runs in one job process spawned by the caller, with a heap
%% cap that kills it. Each document gets a fresh instance (no state
%% survives from one document to the next), finite fuel, a call depth,
%% a host-call and a page limit, and is destroyed after its call. The
%% caller enforces a wall-clock deadline per document by killing the
%% job; the remaining documents continue in a new one. Rows a guest
%% emits are staged in the job and reported only when its call returns.
%%
%% Guest imports (`barrel_v1'):
%% <ul>
%% <li>`field(slot, dest, capacity) -> len': copies the slot's value, as
%%     wire CBOR, to guest memory and returns its length, or -1 when the
%%     document lacks the field or it has another type. A value larger
%%     than the capacity traps.</li>
%% <li>`emit(key, key_len, value, value_len)': stages one row. Key and
%%     value are CBOR (integers, UTF-8 texts, booleans, null, arrays) and
%%     must match the view's declared types.</li>
%% <li>`input(dest, capacity) -> len': for a reducer, copies its batch,
%%     a CBOR array of values (or of partials when rereducing), and
%%     returns its length. A batch larger than the capacity traps.</li>
%% <li>`output(ptr, len)': for a reducer, its result, CBOR of the
%%     reducer's value type within `max_value_bytes', given exactly
%%     once.</li>
%% </ul>
%% Every instance is given all four imports, because instantiation
%% resolves them all; each call fixes its role. A map that calls `input'
%% or `output', or a reducer that calls `field' or `emit', traps with
%% `{import_not_allowed, Role, Name}'.
-module(barrel_design_guest).

-export([run/4, reduce/5, bind_job/2]).

-define(SLOTS, '$barrel_design_slots').
-define(ROWS, '$barrel_design_rows').
-define(BUDGET, '$barrel_design_budget').
-define(TYPES, '$barrel_design_types').
-define(ROLE, '$barrel_design_role').
-define(INPUT, '$barrel_design_input').
-define(OUTPUT, '$barrel_design_output').
-define(I64_MIN, -(1 bsl 63)).
-define(I64_MAX, (1 bsl 63) - 1).

-type result() :: {ok, [{barrel_design_key:key(), barrel_design_key:key()}]}
                | {error, term()}.
-export_type([result/0]).

%% @doc Map each document; results come back in document order. Opts:
%% `slot', the barrel_design_slots slot the caller holds (required: no
%% guest runs outside the node's budget), and `retries' for a document
%% that timed out or whose job died (default 2) before its error is
%% reported.
-spec run(term(), map(), [map()], map()) -> [result()].
run(_Module, _Spec, [], _Opts) ->
    [];
run(Module, Spec, Docs, #{slot := Slot} = Opts) ->
    Retries = maps:get(retries, Opts, 2),
    Indexed = lists:zip(lists:seq(1, length(Docs)), Docs),
    batch(Module, Spec#{slot => Slot}, Indexed, Retries, Retries, []);
run(_Module, _Spec, _Docs, _Opts) ->
    error(no_slot).

batch(_Module, _Spec, [], _Left, _Retries, Acc) ->
    lists:reverse(Acc);
batch(Module, #{slot := Slot} = Spec, Pending, Left, Retries, Acc) ->
    #{limits := #{timeout_ms := Timeout, max_heap_words := Heap}} = Spec,
    Ref = make_ref(),
    Parent = self(),
    {Job, Mon} = spawn_opt(fun() -> job(Parent, Ref, Module, Spec, Pending) end,
                           [monitor, {message_queue_data, off_heap},
                            {max_heap_size, #{size => Heap, kill => true,
                                              error_logger => false}}]),
    %% bound before it starts: the slot then lives until the job is gone
    case ?MODULE:bind_job(Slot, Job) of
        {error, revoked} ->
            ok = stop_job(Job, Mon),
            lists:reverse(Acc) ++ [{error, revoked} || _ <- Pending];
        ok ->
            Job ! {Ref, go},
            batch_result(collect(Ref, Job, Mon, Pending, Timeout, Slot, Acc), Module, Spec,
                         Pending, Left, Retries)
    end.

batch_result(Collected, Module, Spec, Pending, Left, Retries) ->
    case Collected of
        {done, Acc1} ->
            lists:reverse(Acc1);
        {failed, I, revoked, Rest, Acc1} ->
            %% the slot's activation is gone: nothing more runs
            lists:reverse(Acc1) ++ [{error, revoked} || _ <- [I | Rest]];
        {failed, I, _Why, Rest, Acc1} when Left > 0 ->
            %% a timeout or a dead job may be transient: the same
            %% document again, after a short pause
            timer:sleep(10 * (Retries - Left + 1)),
            batch(Module, Spec, [lists:keyfind(I, 1, Pending) | Rest], Left - 1,
                  Retries, Acc1);
        {failed, _I, Why, Rest, Acc1} ->
            batch(Module, Spec, Rest, Retries, Retries, [{error, Why} | Acc1])
    end.

%% The runner binds through this call, so a test can hold it between
%% the job's spawn and its bind.
-spec bind_job(barrel_design_slots:slot(), pid()) -> ok | {error, revoked}.
bind_job(Slot, Job) ->
    barrel_design_slots:bind(Slot, Job).

stop_job(Job, Mon) ->
    exit(Job, kill),
    receive {'DOWN', Mon, process, Job, _} -> ok end.

%% Why a job died: revoked when told so, or when the manager that granted
%% its slot is gone; its own failure otherwise. A timeout is neither.
death({shutdown, revoked}, _Slot) -> revoked;
death(Reason, Slot) ->
    case barrel_design_slots:granted_by_live(Slot) of
        true -> {worker_died, died(Reason)};
        false -> revoked
    end.

%% Wait for each pending document's result within its deadline.
collect(Ref, Job, Mon, [], _Timeout, _Slot, Acc) ->
    receive
        {Ref, done} -> ok;
        {'DOWN', Mon, process, Job, _} -> ok
    after 1000 -> exit(Job, kill)
    end,
    erlang:demonitor(Mon, [flush]),
    {done, Acc};
collect(Ref, Job, Mon, [{I, _} | Rest], Timeout, Slot, Acc) ->
    receive
        {Ref, I, Result} ->
            collect(Ref, Job, Mon, Rest, Timeout, Slot, [Result | Acc]);
        {'DOWN', Mon, process, Job, Reason} ->
            {failed, I, death(Reason, Slot), Rest, Acc}
    after Timeout ->
        exit(Job, kill),
        receive {'DOWN', Mon, process, Job, _} -> ok end,
        flush(Ref),
        {failed, I, timeout, Rest, Acc}
    end.

died(killed) -> killed;
died(Reason) -> Reason.

flush(Ref) ->
    receive {Ref, _, _} -> flush(Ref); {Ref, done} -> flush(Ref)
    after 0 -> ok
    end.

%%====================================================================
%% Job process
%%====================================================================

job(Parent, Ref, Module, Spec, Pending) ->
    PMon = erlang:monitor(process, Parent),
    receive
        {Ref, go} -> ok;
        {'DOWN', PMon, process, Parent, _} -> exit(normal)
    end,
    lists:foreach(fun({I, Doc}) ->
        receive {'DOWN', PMon, process, Parent, _} -> exit(normal)
        after 0 -> ok
        end,
        Parent ! {Ref, I, map_doc(Module, Spec, Doc)}
    end, Pending),
    Parent ! {Ref, done}.

map_doc(Module, #{export := Export, fields := Fields, key := Key, value := Value,
                  limits := L}, Doc) ->
    #{fuel := Fuel, max_depth := Depth, max_host_calls := Calls,
      max_memory_pages := Pages, max_rows := Rows, max_key_bytes := KeyBytes,
      max_value_bytes := ValueBytes, max_field_bytes := FieldBytes} = L,
    put(?SLOTS, list_to_tuple([slot(P, T, Doc, FieldBytes) || {P, T} <- Fields])),
    put(?ROWS, []),
    put(?BUDGET, {Rows, KeyBytes, ValueBytes}),
    put(?TYPES, {Key, Value}),
    put(?ROLE, map),
    Limits = #{fuel => Fuel, max_depth => Depth, max_host_calls => Calls,
               max_memory_pages => Pages},
    barrel_design_stats:bump(guest_calls),
    Result = instantiate_and_call(Module, imports(), Limits, Export),
    case Result of
        {ok, _} -> ok;
        {error, _} -> barrel_design_stats:bump(guest_errors)
    end,
    Result.

instantiate_and_call(Module, Imports, Limits, Export) ->
    try wasm:instantiate(Module, Imports, Limits) of
        {ok, Inst} ->
            try wasm:call(Inst, Export, []) of
                {ok, []} -> {ok, lists:reverse(get(?ROWS))};
                {ok, _} -> {error, unexpected_results};
                {error, E} -> {error, classify(E)}
            after
                wasm:destroy(Inst)
            end;
        {error, E} ->
            {error, classify(E)}
    after
        erase(?SLOTS), erase(?ROWS), erase(?BUDGET), erase(?TYPES), erase(?ROLE)
    end.

imports() ->
    #{{<<"barrel_v1">>, <<"field">>} => fun field/2,
      {<<"barrel_v1">>, <<"emit">>} => fun emit/2,
      {<<"barrel_v1">>, <<"input">>} => fun input/2,
      {<<"barrel_v1">>, <<"output">>} => fun output/2}.

%%====================================================================
%% Reducers
%%====================================================================

%% @doc Run a reducer once over `Batch': values (`rereduce' false) or
%% partials (true). Spec: `export', `value' (the reducer's value spec)
%% and the view's `limits'. Opts: the caller's `slot' (required) and an
%% optional absolute `deadline' (monotonic milliseconds) that shortens
%% the call's own `timeout_ms'. Returns the reducer's output or why it
%% failed; the instance is fresh and destroyed after the call.
-spec reduce(term(), map(), [term()], boolean(), map()) -> {ok, term()} | {error, term()}.
reduce(Module, #{limits := #{timeout_ms := T0, max_heap_words := Heap}} = Spec, Batch, Rereduce,
       #{slot := Slot} = Opts) ->
    Timeout = case maps:get(deadline, Opts, infinity) of
        infinity -> T0;
        D -> max(0, min(T0, D - erlang:monotonic_time(millisecond)))
    end,
    Ref = make_ref(),
    Parent = self(),
    {Job, Mon} = spawn_opt(fun() -> reduce_job(Parent, Ref, Module, Spec, Batch, Rereduce) end,
                           [monitor, {message_queue_data, off_heap},
                            {max_heap_size, #{size => Heap, kill => true, error_logger => false}}]),
    case ?MODULE:bind_job(Slot, Job) of
        {error, revoked} ->
            ok = stop_job(Job, Mon),
            {error, revoked};
        ok ->
            Job ! {Ref, go},
            receive
                {Ref, result, Result} ->
                    receive {'DOWN', Mon, process, Job, _} -> ok end,
                    Result;
                {'DOWN', Mon, process, Job, Reason} ->
                    case death(Reason, Slot) of
                        revoked -> {error, revoked};
                        Why -> {error, Why}
                    end
            after Timeout ->
                exit(Job, kill),
                receive {'DOWN', Mon, process, Job, _} -> ok end,
                receive {Ref, result, _} -> ok after 0 -> ok end,
                {error, timeout}
            end
    end;
reduce(_Module, _Spec, _Batch, _Rereduce, _Opts) ->
    error(no_slot).

reduce_job(Parent, Ref, Module, #{export := Export, value := Value, limits := L}, Batch, Rereduce) ->
    PMon = erlang:monitor(process, Parent),
    receive
        {Ref, go} -> ok;
        {'DOWN', PMon, process, Parent, _} -> exit(normal)
    end,
    #{fuel := Fuel, max_depth := Depth, max_host_calls := Calls,
      max_memory_pages := Pages, max_value_bytes := ValueBytes} = L,
    put(?ROLE, reduce),
    put(?INPUT, barrel_docdb_codec_cbor:encode_wire(Batch)),
    put(?OUTPUT, none),
    put(?TYPES, {none, Value}),
    put(?BUDGET, {0, 0, ValueBytes}),
    Limits = #{fuel => Fuel, max_depth => Depth, max_host_calls => Calls,
               max_memory_pages => Pages},
    barrel_design_stats:bump(guest_calls),
    Flag = case Rereduce of true -> 1; false -> 0 end,
    Result = try wasm:instantiate(Module, imports(), Limits) of
        {ok, Inst} ->
            try wasm:call(Inst, Export, [Flag]) of
                {ok, []} ->
                    case get(?OUTPUT) of
                        {value, V} -> {ok, V};
                        none -> {error, no_output}
                    end;
                {ok, _} -> {error, unexpected_results};
                {error, E} -> {error, classify(E)}
            after
                wasm:destroy(Inst)
            end;
        {error, E} ->
            {error, classify(E)}
    after
        erase(?ROLE), erase(?INPUT), erase(?OUTPUT), erase(?TYPES), erase(?BUDGET)
    end,
    case Result of
        {ok, _} -> ok;
        {error, _} -> barrel_design_stats:bump(guest_errors)
    end,
    Parent ! {Ref, result, Result}.

classify(#{kind := host_error, ctx := #{reason := Reason}}) -> Reason;
classify(#{kind := Kind}) -> Kind.

%%====================================================================
%% Imports
%%====================================================================

field(Ctx, Args) ->
    case get(?ROLE) of
        map -> field_(Ctx, Args);
        Role -> {trap, {import_not_allowed, Role, field}}
    end.

field_(Ctx, [Slot, Ptr, Cap]) ->
    Slots = get(?SLOTS),
    case Slot >= 0 andalso Slot < tuple_size(Slots) of
        false ->
            {trap, {bad_slot, Slot}};
        true ->
            case element(Slot + 1, Slots) of
                missing -> {ok, [-1]};
                too_large -> {trap, {field_too_large, Slot}};
                Bin when byte_size(Bin) > (Cap band 16#FFFFFFFF) ->
                    {trap, {field_capacity, Slot}};
                Bin ->
                    case wasm:write_memory(Ctx, Ptr band 16#FFFFFFFF, Bin) of
                        ok -> {ok, [byte_size(Bin)]};
                        {error, _} -> {trap, out_of_bounds}
                    end
            end
    end.

emit(Ctx, Args) ->
    case get(?ROLE) of
        map -> emit_(Ctx, Args);
        Role -> {trap, {import_not_allowed, Role, emit}}
    end.

emit_(Ctx, [KP, KL0, VP, VL0]) ->
    {RowsLeft, MaxKey, MaxValue} = get(?BUDGET),
    KL = KL0 band 16#FFFFFFFF,
    VL = VL0 band 16#FFFFFFFF,
    if
        RowsLeft =< 0 -> {trap, too_many_rows};
        KL > MaxKey -> {trap, key_too_large};
        VL > MaxValue -> {trap, value_too_large};
        true ->
            case {wasm:read_memory(Ctx, KP band 16#FFFFFFFF, KL),
                  wasm:read_memory(Ctx, VP band 16#FFFFFFFF, VL)} of
                {{ok, KBin}, {ok, VBin}} -> stage(KBin, VBin, RowsLeft, MaxKey, MaxValue);
                _ -> {trap, out_of_bounds}
            end
    end.

stage(KBin, VBin, RowsLeft, MaxKey, MaxValue) ->
    {KeySpec, ValueSpec} = get(?TYPES),
    case {barrel_design_cbor:decode(KBin), barrel_design_cbor:decode(VBin)} of
        {{ok, Key}, {ok, Value}} ->
            case key_ok(KeySpec, Key) andalso type_ok(maps:get(type, ValueSpec), Value) of
                true ->
                    put(?ROWS, [{Key, Value} | get(?ROWS)]),
                    put(?BUDGET, {RowsLeft - 1, MaxKey, MaxValue}),
                    {ok, []};
                false ->
                    {trap, invalid_row}
            end;
        _ ->
            {trap, invalid_cbor}
    end.

input(Ctx, [Ptr, Cap]) ->
    case get(?ROLE) of
        reduce ->
            Bin = get(?INPUT),
            case byte_size(Bin) > (Cap band 16#FFFFFFFF) of
                true -> {trap, input_capacity};
                false ->
                    case wasm:write_memory(Ctx, Ptr band 16#FFFFFFFF, Bin) of
                        ok -> {ok, [byte_size(Bin)]};
                        {error, _} -> {trap, out_of_bounds}
                    end
            end;
        Role ->
            {trap, {import_not_allowed, Role, input}}
    end.

output(Ctx, [Ptr, Len0]) ->
    case {get(?ROLE), get(?OUTPUT)} of
        {reduce, none} ->
            {_, _, MaxValue} = get(?BUDGET),
            Len = Len0 band 16#FFFFFFFF,
            case Len > MaxValue of
                true -> {trap, value_too_large};
                false ->
                    case wasm:read_memory(Ctx, Ptr band 16#FFFFFFFF, Len) of
                        {ok, Bin} ->
                            {none, #{type := T}} = get(?TYPES),
                            case barrel_design_cbor:decode(Bin) of
                                {ok, V} ->
                                    case type_ok(T, V) of
                                        true -> put(?OUTPUT, {value, V}), {ok, []};
                                        false -> {trap, invalid_output}
                                    end;
                                {error, _} ->
                                    {trap, invalid_cbor}
                            end;
                        {error, _} ->
                            {trap, out_of_bounds}
                    end
            end;
        {reduce, {value, _}} ->
            {trap, output_twice};
        {Role, _} ->
            {trap, {import_not_allowed, Role, output}}
    end.

key_ok({array, Comps}, Key) when is_list(Key), length(Key) =:= length(Comps) ->
    lists:all(fun({#{type := T}, V}) -> type_ok(T, V) end, lists:zip(Comps, Key));
key_ok({array, _}, _Key) -> false;
key_ok({scalar, #{type := T}}, Key) -> type_ok(T, Key).

type_ok(text, V) -> is_binary(V);
type_ok(i64, V) -> is_integer(V);
type_ok(bool, V) -> is_boolean(V);
type_ok(any, V) -> barrel_design_key:valid(V).

%%====================================================================
%% Field slots (host side, before the call)
%%====================================================================

slot(Path, Type, Doc, Max) ->
    case lookup(Path, Doc) of
        not_found -> missing;
        {ok, V} ->
            case typed(Type, V, Max) of
                false -> missing;
                too_large -> too_large;
                true ->
                    Bin = barrel_docdb_codec_cbor:encode_wire(V),
                    case byte_size(Bin) > Max of
                        true -> too_large;
                        false -> Bin
                    end
            end
    end.

typed(text, V, _) -> is_binary(V) andalso unicode:characters_to_binary(V) =:= V;
typed(i64, V, _) -> is_integer(V) andalso V >= ?I64_MIN andalso V =< ?I64_MAX;
typed(bool, V, _) -> is_boolean(V);
typed({array, E}, V, Max) when is_list(V) ->
    case length(V) > Max of
        true -> too_large;
        false -> lists:all(fun(X) -> typed(E, X, Max) end, V)
    end;
typed({array, _}, _V, _) -> false;
typed(any, _V, _) -> true.

lookup([], V) -> {ok, V};
lookup([K | Rest], M) when is_map(M), is_binary(K) ->
    case maps:find(K, M) of
        {ok, V} -> lookup(Rest, V);
        error -> not_found
    end;
lookup([I | Rest], L) when is_list(L), is_integer(I), I >= 0, I < length(L) ->
    lookup(Rest, lists:nth(I + 1, L));
lookup(_, _) -> not_found.
