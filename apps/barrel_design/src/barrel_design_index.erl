%% @doc Row layout and reads of a view index.
%%
%% In the derived store of a database, with V the view's 8-byte id and
%% G a 32-bit generation:
%% <ul>
%% <li>`r V G Key DocId Ord' a row; its value is `{Value, ExpiresAt}'.
%%     Key and DocId use barrel_design_key's encoding, Ord is the
%%     emission ordinal, so a document can emit the same key twice;</li>
%% <li>`b V G DocId' the document's current rows and revision;</li>
%% <li>`e V G DocId' the error of the document's last map, if any;</li>
%% <li>`s V' the view state: generations, definitions, checkpoints.</li>
%% </ul>
%% The indexer replaces a document's rows, its reverse entry, its error
%% and the state's checkpoint in one write batch.
-module(barrel_design_index).

-export([view_id/2, state_key/1, read_state/2, read_state/3, state_op/2, persisted_states/1]).
-export([doc_ops/6, reverse_keys/3, generation_ranges/2, view_ranges/1]).
-export([query/6, bounds_for/2, resume_key/2, reduce_mode/2]).

-define(MAX_LIMIT, 10000).
-define(DEFAULT_LIMIT, 100).
-define(DEFAULT_SCAN, 100000).
-define(I64_MIN, -(1 bsl 63)).
-define(I64_MAX, (1 bsl 63) - 1).

%%====================================================================
%% Keys and state
%%====================================================================

-spec view_id(binary(), binary()) -> binary().
view_id(Design, View) ->
    binary:part(crypto:hash(sha256, <<Design/binary, 0, View/binary>>), 0, 8).

state_key(V) -> <<"s", V/binary>>.

%% @doc Every view state the store holds, running or not.
-spec persisted_states(barrel_design_store:store()) -> [{binary(), map()}].
persisted_states(Store) ->
    lists:reverse(barrel_design_store:fold(Store, <<"s">>, <<"t">>,
        fun(<<"s", V:8/binary>>, Bin, Acc) -> {ok, [{V, binary_to_term(Bin)} | Acc]};
           (_K, _V, Acc) -> {ok, Acc}
        end, [], undefined)).

-spec read_state(barrel_design_store:store(), binary()) -> {ok, map()} | not_found.
read_state(Store, V) ->
    case barrel_design_store:get(Store, state_key(V)) of
        {ok, Bin} -> {ok, binary_to_term(Bin)};
        not_found -> not_found
    end.

-spec read_state(barrel_design_store:store(), binary(), rocksdb:snapshot_handle()) ->
    {ok, map()} | not_found.
read_state(Store, V, Snap) ->
    case barrel_design_store:get(Store, state_key(V), Snap) of
        {ok, Bin} -> {ok, binary_to_term(Bin)};
        not_found -> not_found
    end.

state_op(V, State) -> {put, state_key(V), term_to_binary(State)}.

row_prefix(V, G) -> <<"r", V/binary, G:32>>.
rev_key(V, G, Id) -> <<"b", V/binary, G:32, Id/binary>>.
err_key(V, G, Id) -> <<"e", V/binary, G:32, Id/binary>>.

%% @doc Key ranges holding a generation's rows, reverse entries and errors.
-spec generation_ranges(binary(), non_neg_integer()) -> [{binary(), binary()}].
generation_ranges(V, G) ->
    [{P, barrel_design_key:after_prefix(P)}
     || P <- [row_prefix(V, G), <<"b", V/binary, G:32>>, <<"e", V/binary, G:32>>]].

%% @doc Key ranges holding every generation of a view: its rows,
%% reverse entries and errors, whatever its persisted state says.
-spec view_ranges(binary()) -> [{binary(), binary()}].
view_ranges(V) ->
    [{P, barrel_design_key:after_prefix(P)} || P <- [<<"r", V/binary>>, <<"b", V/binary>>,
                                                     <<"e", V/binary>>]].

%% @doc Reverse entry keys for a batch of document ids.
-spec reverse_keys(binary(), non_neg_integer(), [binary()]) -> [binary()].
reverse_keys(V, G, Ids) -> [rev_key(V, G, Id) || Id <- Ids].

%% @doc Operations replacing one document's contributions. Old is its
%% reverse entry (or none); Result is the map's outcome for the current
%% revision (`skip' when the document is gone or not selected).
-spec doc_ops(binary(), non_neg_integer(), binary(), {binary(), non_neg_integer()},
              not_found | {ok, binary()} | {error, term()},
              {ok, [term()]} | {error, term()} | skip) -> list().
doc_ops(V, G, Id, {Rev, Expires}, Old, Result) ->
    Prefix = row_prefix(V, G),
    EncId = barrel_design_key:encode(Id),
    Drop = case Old of
        {ok, Bin} ->
            #{rows := OldRows} = binary_to_term(Bin),
            [{delete, <<Prefix/binary, Suffix/binary>>} || Suffix <- OldRows];
        _ -> []
    end,
    case Result of
        {ok, []} ->
            Drop ++ [{delete, rev_key(V, G, Id)}, {delete, err_key(V, G, Id)}];
        skip ->
            Drop ++ [{delete, rev_key(V, G, Id)}, {delete, err_key(V, G, Id)}];
        {ok, Rows} ->
            {Puts, Suffixes, _} = lists:foldl(fun({Key, Value}, {P, S, Ord}) ->
                Suffix = <<(barrel_design_key:encode(Key))/binary, EncId/binary, Ord:32>>,
                {[{put, <<Prefix/binary, Suffix/binary>>, term_to_binary({Value, Expires})} | P],
                 [Suffix | S], Ord + 1}
            end, {[], [], 0}, Rows),
            Drop ++ lists:reverse(Puts)
                ++ [{put, rev_key(V, G, Id), term_to_binary(#{rev => Rev, rows => lists:reverse(Suffixes)})},
                    {delete, err_key(V, G, Id)}];
        {error, Why} ->
            Drop ++ [{delete, rev_key(V, G, Id)},
                     {put, err_key(V, G, Id), term_to_binary(#{rev => Rev, class => Why})}]
    end.

%%====================================================================
%% Queries
%%====================================================================

%% @doc Raw key bounds [Lower, Upper) for the selection options:
%% `key', `key_prefix', `start_key'/`end_key' with `inclusive_end'
%% (default true), and `bounds' (already encoded).
-spec bounds_for(map(), map()) -> {ok, {binary(), binary() | infinity}} | {error, term()}.
bounds_for(_View, Opts) ->
    try
        All = {<<>>, infinity},
        B0 = case maps:find(bounds, Opts) of
            {ok, {L, U}} when is_binary(L), (is_binary(U) orelse U =:= infinity) -> {L, U};
            {ok, Other} -> throw({invalid_bounds, Other});
            error -> All
        end,
        B1 = case maps:find(key, Opts) of
            {ok, K} -> intersect(B0, exact(enc(K)));
            error -> B0
        end,
        B2 = case maps:find(key_prefix, Opts) of
            {ok, P} when is_list(P) ->
                Pre = barrel_design_key:prefix(check_key(P)),
                intersect(B1, {Pre, barrel_design_key:after_prefix(Pre)});
            {ok, P} -> throw({invalid_key_prefix, P});
            error -> B1
        end,
        B3 = case maps:find(start_key, Opts) of
            {ok, S} -> intersect(B2, {enc(S), infinity});
            error -> B2
        end,
        B4 = case maps:find(end_key, Opts) of
            {ok, E} ->
                case maps:get(inclusive_end, Opts, true) of
                    true -> intersect(B3, {<<>>, barrel_design_key:after_prefix(enc(E))});
                    false -> intersect(B3, {<<>>, enc(E)})
                end;
            error -> B3
        end,
        {ok, B4}
    catch
        throw:Why -> {error, Why}
    end.

exact(Enc) -> {Enc, barrel_design_key:after_prefix(Enc)}.

enc(K) -> barrel_design_key:encode(check_key(K)).

check_key(K) ->
    case barrel_design_key:valid(K) of
        true -> K;
        false -> throw({invalid_key, K})
    end.

intersect({L1, U1}, {L2, U2}) -> {max(L1, L2), min_upper(U1, U2)}.

min_upper(infinity, U) -> U;
min_upper(U, infinity) -> U;
min_upper(A, B) -> min(A, B).

%% @doc Read rows or grouped totals of the published generation G under
%% Snap, the snapshot the caller read the view state with. `reduce'
%% totals with the view's reducer, grouped by the first `group_level'
%% key components (`exact' for whole keys); `limit' rows or groups per
%% call; `max_scan' rows folded per call, expired ones included.
%%
%% `position' resumes a read at a position an earlier page returned, and
%% `now' fixes the instant expiry is judged at. The meta carries `start',
%% the position of this page's first row, `next', the position after it
%% when more may follow, and `now'.
-spec query(barrel_design_store:store(), rocksdb:snapshot_handle(), binary(),
            non_neg_integer(), map(), map()) ->
    {ok, [map()], map()} | {error, term()}.
query(Store, Snap, V, G, View, Opts) ->
    Pos = maps:get(position, Opts, #{}),
    Now = maps:get(now, Opts, erlang:system_time(millisecond)),
    Limit = case maps:get(limit, Opts, ?DEFAULT_LIMIT) of
        L when is_integer(L), L >= 1 -> min(L, ?MAX_LIMIT);
        _ -> invalid
    end,
    Reduce = reduce_mode(View, Opts),
    case {Reduce, bounds_for(View, Opts)} of
        _ when Limit =:= invalid -> {error, {invalid_limit, maps:get(limit, Opts)}};
        {{error, _} = E, _} -> E;
        {_, {error, _} = E} -> E;
        {_, {ok, {Lower, Upper}}} ->
            Prefix = row_prefix(V, G),
            PLow = <<Prefix/binary, Lower/binary>>,
            PHigh = case Upper of
                infinity -> barrel_design_key:after_prefix(Prefix);
                _ -> <<Prefix/binary, Upper/binary>>
            end,
            Start = max(PLow, resume_key(Pos, PLow)),
            Group0 = maps:get(group, Pos, undefined),
            Base = #{start => Start, group => Group0, now => Now},
            case Start >= PHigh of
                true -> {ok, [], Base};
                false ->
                    Ctx = #{prefix => Prefix, now => Now, limit => Limit,
                            scan => maps:get(max_scan, Opts, ?DEFAULT_SCAN),
                            deadline => maps:get(deadline, Opts, infinity)},
                    Result = case Reduce of
                        false -> read_rows(Store, Start, PHigh, Ctx, Snap);
                        {true, Fun0, Level} ->
                            Fun = reducer(Fun0, Opts),
                            read_groups(Store, Start, PHigh, Ctx#{fn => Fun, level => Level},
                                        resumed(Fun, Group0, Pos), Snap)
                    end,
                    case Result of
                        {ok, Rows, Meta} -> {ok, Rows, maps:merge(Base, Meta)};
                        {error, _} = Error -> Error
                    end
            end
    end.

%% A Wasm reducer is run through the caller's `reducer' function, which
%% holds the module, slot and deadline.
reducer(#{module := _} = Spec, #{reducer := R}) -> {wasm, R#{spec => Spec}};
reducer(#{module := _}, _Opts) -> error(no_reducer_runtime);
reducer(Builtin, _Opts) -> Builtin.

%% A group carried in a position: a built-in total, or a Wasm partial
%% that covers the group up to the position's key.
resumed({wasm, R}, {GKey, {partial, P}}, #{after_key := K}) ->
    {GKey, barrel_design_reduce:resume(R, P, K)};
resumed(_Fun, Group, _Pos) ->
    Group.

%% The first key a position resumes at: `start' is inclusive, `after'
%% the byte successor of a key (the key followed by 0).
-spec resume_key(map(), binary()) -> binary().
resume_key(#{start := S}, _Default) -> S;
resume_key(#{after_key := K}, _Default) -> <<K/binary, 0>>;
resume_key(_, Default) -> Default.

reduce_mode(#{reduce := R}, Opts) ->
    case maps:get(reduce, Opts, R =/= none) of
        false -> false;
        true when R =:= none -> {error, no_reducer};
        true ->
            case maps:get(group_level, Opts, 0) of
                exact -> {true, R, exact};
                N when is_integer(N), N >= 0 -> {true, R, N};
                Other -> {error, {invalid_group_level, Other}}
            end
    end.

read_rows(Store, Start, Upper, #{prefix := Prefix, now := Now, limit := Limit,
                                 scan := Scan, deadline := Deadline}, Snap) ->
    PLen = byte_size(Prefix),
    %% the deadline is checked from the second row on: every call moves
    Fold = fun(K, Val, {Scanned, N, Acc, Last} = A) ->
        case Last =/= undefined andalso past(Deadline) of
            true -> {stop, {Scanned, N, Acc, Last, deadline}};
            false -> row_step(K, Val, A, PLen, Now, Limit, Scan)
        end
    end,
    case barrel_design_store:fold(Store, Start, Upper, Fold, {0, 0, [], undefined}, Snap) of
        {_, _, Rows, Last, deadline} ->
            {ok, lists:reverse(Rows), #{next => #{after_key => Last}, timeout => true}};
        {_, _, Rows, Last, stopped} ->
            {ok, lists:reverse(Rows), #{next => #{after_key => Last}}};
        {_, _, Rows, _Last} ->
            {ok, lists:reverse(Rows), #{}}
    end.

row_step(K, Val, {Scanned, N, Acc, _Last}, PLen, Now, Limit, Scan) ->
        Scanned1 = Scanned + 1,
        {N1, Acc1} = case binary_to_term(Val) of
            {_, Exp} when is_integer(Exp), Exp > 0, Exp =< Now ->
                {N, Acc};
            {Value, _} ->
                <<_:PLen/binary, Rest/binary>> = K,
                {Key, Id} = split_row(Rest),
                {N + 1, [#{id => Id, key => Key, value => Value} | Acc]}
        end,
        case N1 >= Limit orelse Scanned1 >= Scan of
            true -> {stop, {Scanned1, N1, Acc1, K, stopped}};
            false -> {ok, {Scanned1, N1, Acc1, K}}
        end.

past(infinity) -> false;
past(Deadline) -> erlang:monotonic_time(millisecond) >= Deadline.

%% Groups are emitted only when complete, each with its final value. A
%% call that reaches its scan budget inside a group carries the partial
%% total in its next position (a Wasm reducer first combines it into one
%% partial); one that reaches its deadline carries what it has without a
%% guest call: a built-in total, or a Wasm partial and the key it covers
%% up to, else it resumes at the group's first row.
read_groups(Store, Start, Upper, #{prefix := Prefix, now := Now, limit := Limit,
                                   scan := Scan, fn := Fn, level := Level,
                                   deadline := Deadline}, Group0, Snap) ->
    PLen = byte_size(Prefix),
    Fold = fun(K, Val, {Scanned, Out, NOut, Group, Last} = A) ->
        case Last =/= undefined andalso past(Deadline) of
            true -> {stop, {Scanned, Out, NOut, Group, Last, deadline}};
            false -> group_step(K, Val, A, PLen, Now, Limit, Scan, Fn, Level)
        end
    end,
    try barrel_design_store:fold(Store, Start, Upper, Fold, {0, [], 0, Group0, undefined}, Snap) of
        {_, Out, _, Group, _Last} ->
            %% the range ended: the open group is complete
            case complete(Fn, Group) of
                {ok, Done} -> groups(lists:reverse(Done ++ Out), #{});
                {deadline, _} -> deadline_stop(Fn, Out, Group, undefined);
                {error, _} = E -> E
            end;
        {_, Out, _, _Open, K, row_started} ->
            %% Limit groups done; the row at K began the next group, so
            %% the next call starts at K itself
            groups(lists:reverse(Out), #{next => #{start => K}});
        {_, Out, _, Group, K, scan} ->
            case scan_carry(Fn, Group) of
                {ok, Carried} ->
                    groups(lists:reverse(Out), #{next => #{after_key => K, group => Carried}});
                {deadline, _} -> deadline_stop(Fn, Out, Group, K);
                {error, _} = E -> E
            end;
        {_, Out, _, Group, K, deadline} ->
            deadline_stop(Fn, Out, Group, K);
        {_, _Out, _, {GKey, _}, _K, {error, Why}} ->
            {error, {reduce_failed, GKey, Why}}
    catch
        throw:{sum_overflow, _} = E -> {error, E}
    end.

group_step(K, Val, {Scanned, Out, NOut, Group, Last}, PLen, Now, Limit, Scan, Fn, Level) ->
    Scanned1 = Scanned + 1,
    case binary_to_term(Val) of
        {_, Exp} when is_integer(Exp), Exp > 0, Exp =< Now ->
            case Scanned1 >= Scan of
                true -> {stop, {Scanned1, Out, NOut, Group, K, scan}};
                false -> {ok, {Scanned1, Out, NOut, Group, K}}
            end;
        {Value, _} ->
            <<_:PLen/binary, Rest/binary>> = K,
            {Key, _Id} = split_row(Rest),
            GKey = group_key(Key, Level),
            Opened = case Group of
                {GKey, Acc} -> {same, Out, NOut, Acc};
                undefined -> {new, Out, NOut};
                {_Done, _} = Prev ->
                    case complete(Fn, Prev) of
                        {ok, Done} -> {new, Done ++ Out, NOut + 1};
                        {deadline, _} -> {deadline, Prev};
                        {error, Why} -> {error, Prev, Why}
                    end
            end,
            case Opened of
                {deadline, Prev1} ->
                    {stop, {Scanned, Out, NOut, Prev1, Last, deadline}};
                {error, Prev1, Why1} ->
                    {stop, {Scanned, Out, NOut, Prev1, Last, {error, Why1}}};
                {new, Out1, NOut1} when NOut1 >= Limit ->
                    {stop, {Scanned1, Out1, NOut1, undefined, K, row_started}};
                {new, Out1, NOut1} ->
                    add(Fn, GKey, init(Fn, K), Value, K, Last, Scanned1, Out1, NOut1, Scan);
                {same, Out1, NOut1, Acc1} ->
                    add(Fn, GKey, Acc1, Value, K, Last, Scanned1, Out1, NOut1, Scan)
            end
    end.

%% Only a Wasm step can stop at the deadline (its guest call ran out of
%% time): the row was not folded in, and the stop carries the state as
%% it was before it.
add(Fn, GKey, Acc, Value, K, Last, Scanned1, Out, NOut, Scan) ->
    case step(Fn, Acc, Value, K) of
        {ok, Acc1} when Scanned1 >= Scan -> {stop, {Scanned1, Out, NOut, {GKey, Acc1}, K, scan}};
        {ok, Acc1} -> {ok, {Scanned1, Out, NOut, {GKey, Acc1}, K}};
        {deadline, Acc1} -> {stop, {Scanned1 - 1, Out, NOut, {GKey, Acc1}, Last, deadline}};
        {error, Why} -> {stop, {Scanned1, Out, NOut, {GKey, Acc}, K, {error, Why}}}
    end.

%% A completed group, as a one-element list of `{GKey, Value}'.
complete(_Fn, undefined) -> {ok, []};
complete({wasm, _}, {GKey, Acc}) ->
    case barrel_design_reduce:finish(Acc) of
        {ok, V} -> {ok, [{GKey, V}]};
        {deadline, _} = D -> D;
        {error, Why} -> {error, {reduce_failed, GKey, Why}}
    end;
complete(_Builtin, {GKey, Acc}) ->
    {ok, [{GKey, final(Acc)}]}.

scan_carry(_Fn, undefined) -> {ok, undefined};
scan_carry({wasm, _}, {GKey, Acc}) ->
    case barrel_design_reduce:checkpoint(Acc) of
        {ok, {P, _K}} -> {ok, {GKey, {partial, P}}};
        {deadline, _} = D -> D;
        {error, Why} -> {error, {reduce_failed, GKey, Why}}
    end;
scan_carry(_Builtin, Group) ->
    {ok, Group}.

%% A deadline: the finished groups, and where to resume. A Wasm group
%% resumes after the key its partial covers, else at its first row; a
%% built-in one after the last row folded, with its total. Without an
%% open group nothing needs carrying.
deadline_stop({wasm, _}, Out, {GKey, Acc}, _Last) ->
    Meta = #{timeout => true, open_group => GKey},
    case {barrel_design_reduce:carry(Acc), Out} of
        {{P, PK}, _} ->
            groups(lists:reverse(Out), Meta#{next => #{after_key => PK, group => {GKey, {partial, P}}}});
        {none, []} ->
            %% nothing finished, nothing carried: no progress to resume from
            groups([], Meta);
        {none, _} ->
            groups(lists:reverse(Out), Meta#{next => #{start => maps:get(first, Acc)}})
    end;
deadline_stop(_Fn, Out, undefined, Last) when is_binary(Last) ->
    groups(lists:reverse(Out), #{next => #{after_key => Last}, timeout => true});
deadline_stop(_Builtin, Out, Group, Last) when is_binary(Last) ->
    groups(lists:reverse(Out), #{next => #{after_key => Last, group => Group}, timeout => true});
deadline_stop(_Fn, Out, _Group, _Last) ->
    groups(lists:reverse(Out), #{timeout => true}).

groups(Groups, Meta) ->
    {ok, [#{key => K, value => V} || {K, V} <- Groups], Meta}.

group_key(Key, exact) -> Key;
group_key(_Key, 0) -> null;
group_key(Key, N) when is_list(Key) -> lists:sublist(Key, N);
group_key(Key, _N) -> Key.

init('_sum', _K) -> {sum, 0};
init('_count', _K) -> {count, 0};
init({wasm, R}, K) -> barrel_design_reduce:new(R, K).

step('_sum', {sum, S}, V, _K) when is_integer(V) -> {ok, {sum, S + V}};
step('_sum', Acc, _V, _K) -> {ok, Acc};
step('_count', {count, N}, _V, _K) -> {ok, {count, N + 1}};
step({wasm, _}, Acc, V, K) -> barrel_design_reduce:add(V, K, Acc).

final({count, N}) -> N;
final({sum, S}) when S >= ?I64_MIN, S =< ?I64_MAX -> S;
final({sum, S}) -> throw({sum_overflow, S}).

%% Row suffix: Key, DocId (both self-delimiting) and a 32-bit ordinal.
split_row(Bin) ->
    {Key, R1} = take_key(Bin),
    {Id, <<_Ord:32>>} = take_key(R1),
    {Key, Id}.

take_key(Bin) ->
    Len = key_len(Bin, 0),
    <<K:Len/binary, R/binary>> = Bin,
    {barrel_design_key:decode(K), R}.

%% Length of the encoded key at the head of Bin.
key_len(Bin, Off) ->
    case binary:at(Bin, Off) of
        T when T =:= 16#01; T =:= 16#02; T =:= 16#03 -> Off + 1;
        16#20 -> Off + 9;
        16#40 -> text_end(Bin, Off + 1);
        16#60 -> array_end(Bin, Off + 1)
    end.

text_end(Bin, I) ->
    case Bin of
        <<_:I/binary, 0, 0, _/binary>> -> I + 2;
        <<_:I/binary, 0, 16#FF, _/binary>> -> text_end(Bin, I + 2);
        _ -> text_end(Bin, I + 1)
    end.

array_end(Bin, I) ->
    case binary:at(Bin, I) of
        0 -> I + 1;
        _ -> array_end(Bin, key_len(Bin, I))
    end.
