%% @doc One group totalled by a Wasm reducer at read time, within bounds.
%%
%% Values arrive in index order (key, document id, ordinal). A leaf call
%% takes 1 to `max_reduce_values' values within `max_reduce_bytes'; a
%% rereduce call takes 2 to `max_reduce_values' partials within the same
%% bytes. Every value and partial is at most `max_value_bytes', and
%% `max_reduce_bytes >= 2 * max_value_bytes + 16', so two partials always
%% fit one call and combining always makes progress.
%%
%% The state is a carried partial P, covering the group from its first
%% row to the row at key K, plus pending partials and a leaf buffer
%% after K: at most two `max_reduce_bytes' of values and P. When the
%% pending partials and P could no longer take another partial, they
%% combine into a new P. A deadline stop carries P and K without a guest
%% call; a scan stop first combines everything into P. The reducer is
%% never called with zero values.
-module(barrel_design_reduce).

-export([new/2, resume/3, add/3, finish/1, checkpoint/1, carry/1]).

%% CBOR array head, at most 9 bytes
-define(HEAD, 9).

-type reducer() :: #{call := fun(([term()], boolean()) -> {ok, term()} | {error, term()}),
                     values := pos_integer(), bytes := pos_integer(),
                     value_bytes := pos_integer()}.
-type state() :: map().
-type step() :: {ok, state()} | {deadline, state()} | {error, term()}.
-export_type([reducer/0, state/0]).

%% @doc A group whose first row is at key `First'.
-spec new(reducer(), binary()) -> state().
new(R, First) ->
    #{r => R, p => undefined, k => undefined, first => First, pend => [],
      leaf => [], ln => 0, lb => 0, lk => undefined}.

%% @doc A group carried in a continuation: P covers it up to key K.
-spec resume(reducer(), term(), binary()) -> state().
resume(R, P, K) ->
    (new(R, K))#{p := {P, cbor_size(P)}, k := K}.

-spec add(term(), binary(), state()) -> step().
add(V, Key, #{r := #{values := F, bytes := RB}, ln := N, lb := B} = S) ->
    VB = cbor_size(V),
    Full = N > 0 andalso (N >= F orelse B + VB + ?HEAD > RB),
    case Full of
        true ->
            case flush_leaf(S) of
                {ok, S1} -> {ok, push(V, VB, Key, S1)};
                Other -> Other
            end;
        false ->
            {ok, push(V, VB, Key, S)}
    end.

push(V, VB, Key, #{leaf := L, ln := N, lb := B} = S) ->
    S#{leaf := [V | L], ln := N + 1, lb := B + VB, lk := Key}.

%% @doc The group's result.
-spec finish(state()) -> {ok, term()} | {deadline, state()} | {error, term()}.
finish(S) ->
    case flush_leaf(S) of
        {ok, #{p := P, pend := Pend} = S1} ->
            case items(P, Pend) of
                [{V, _}] -> {ok, V};
                Items -> call([V || {V, _} <- Items], true, S1, fun(V, _) -> {ok, V} end)
            end;
        Other ->
            Other
    end.

%% @doc Everything folded into one partial, for a scan stop: `{P, K}'.
-spec checkpoint(state()) -> {ok, {term(), binary()}} | {deadline, state()} | {error, term()}.
checkpoint(S) ->
    case flush_leaf(S) of
        {ok, #{p := P, pend := []} = S1} when P =/= undefined ->
            {ok, {element(1, P), maps:get(k, S1)}};
        {ok, #{p := P, pend := Pend} = S1} ->
            [{_, _, LastKey} | _] = Pend,
            case items(P, Pend) of
                [{V, _}] -> {ok, {V, LastKey}};
                Items -> call([V || {V, _} <- Items], true, S1,
                              fun(V, _) -> {ok, {V, LastKey}} end)
            end;
        Other ->
            Other
    end.

%% @doc What a deadline stop can carry without calling the guest: the
%% partial P and the key it covers up to, or none.
-spec carry(state()) -> {term(), binary()} | none.
carry(#{p := {P, _}, k := K}) -> {P, K};
carry(_) -> none.

%%====================================================================
%% Internal
%%====================================================================

flush_leaf(#{ln := 0} = S) ->
    {ok, S};
flush_leaf(#{leaf := L, lk := LastKey} = S) ->
    call(lists:reverse(L), false, S, fun(V, S1) ->
        #{pend := Pend} = S1,
        combine_if_full(S1#{pend := [{V, cbor_size(V), LastKey} | Pend], leaf := [], ln := 0, lb := 0})
    end).

%% Combine before the carried partial and the pending ones could no
%% longer take one more partial.
combine_if_full(#{r := #{values := F, bytes := RB, value_bytes := VB}, p := P, pend := Pend} = S) ->
    Items = items(P, Pend),
    Bytes = lists:sum([B || {_, B} <- Items]),
    case length(Items) >= F orelse Bytes + VB + ?HEAD > RB of
        true ->
            [{_, _, LastKey} | _] = Pend,
            call([V || {V, _} <- Items], true, S, fun(V, S1) ->
                {ok, S1#{p := {V, cbor_size(V)}, k := LastKey, pend := []}}
            end);
        false ->
            {ok, S}
    end.

items(undefined, Pend) -> [{V, B} || {V, B, _} <- lists:reverse(Pend)];
items(P, Pend) -> [P | items(undefined, Pend)].

call(Batch, Rereduce, #{r := #{call := Call}} = S, Then) ->
    case Call(Batch, Rereduce) of
        {ok, V} -> Then(V, S);
        {error, deadline} -> {deadline, S};
        {error, _} = Error -> Error
    end.

cbor_size(V) ->
    byte_size(barrel_docdb_codec_cbor:encode_wire(V)).
