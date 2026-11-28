%% @doc Deterministic CBOR (RFC 8949 section 4.2.1) for what barrel_design
%% signs or authenticates: cursor tokens and publication statements.
%%
%% Definite lengths, shortest integer forms, map keys sorted by their
%% encoded bytes. Integers must fit 64 bits; anything else is refused
%% rather than truncated. A binary is a UTF-8 text string, `{bytes, B}'
%% a byte string; `null', `true' and `false' are the simple values.
%% Decoding returns both string kinds as binaries.
-module(barrel_design_dcbor).

-export([encode/1, decode/1]).

-define(U64_MAX, 18446744073709551615).

-spec encode(term()) -> binary().
encode(N) when is_integer(N), N >= 0, N =< ?U64_MAX -> head(0, N);
encode(N) when is_integer(N), N < 0, -1 - N =< ?U64_MAX -> head(1, -1 - N);
encode(N) when is_integer(N) -> error({out_of_range, N});
encode({bytes, B}) when is_binary(B) -> <<(head(2, byte_size(B)))/binary, B/binary>>;
encode(B) when is_binary(B) ->
    case unicode:characters_to_binary(B, utf8, utf8) of
        B -> <<(head(3, byte_size(B)))/binary, B/binary>>;
        _ -> error({not_utf8, B})
    end;
encode(L) when is_list(L) ->
    iolist_to_binary([head(4, length(L)) | [encode(E) || E <- L]]);
encode(M) when is_map(M) ->
    Pairs = lists:sort([{encode(K), encode(V)} || {K, V} <- maps:to_list(M)]),
    iolist_to_binary([head(5, length(Pairs)) | [[K, V] || {K, V} <- Pairs]]);
encode(false) -> <<16#F4>>;
encode(true) -> <<16#F5>>;
encode(null) -> <<16#F6>>;
encode(Other) -> error({not_encodable, Other}).

head(Major, N) when N < 24 -> <<Major:3, N:5>>;
head(Major, N) when N < 16#100 -> <<Major:3, 24:5, N:8>>;
head(Major, N) when N < 16#10000 -> <<Major:3, 25:5, N:16>>;
head(Major, N) when N < 16#100000000 -> <<Major:3, 26:5, N:32>>;
head(Major, N) -> <<Major:3, 27:5, N:64>>.

-spec decode(binary()) -> {ok, term()} | {error, invalid_cbor}.
decode(Bin) when is_binary(Bin) ->
    try value(Bin) of
        {V, <<>>} -> {ok, V};
        _ -> {error, invalid_cbor}
    catch
        _:_ -> {error, invalid_cbor}
    end.

value(<<0:3, I:5, R/binary>>) -> arg(I, R);
value(<<1:3, I:5, R/binary>>) -> {N, R1} = arg(I, R), {-1 - N, R1};
value(<<2:3, I:5, R/binary>>) -> {N, R1} = arg(I, R), <<B:N/binary, R2/binary>> = R1, {B, R2};
value(<<3:3, I:5, R/binary>>) -> {N, R1} = arg(I, R), <<B:N/binary, R2/binary>> = R1, {B, R2};
value(<<4:3, I:5, R/binary>>) -> {N, R1} = arg(I, R), items(N, R1, []);
value(<<5:3, I:5, R/binary>>) -> {N, R1} = arg(I, R), pairs(N, R1, #{});
value(<<16#F4, R/binary>>) -> {false, R};
value(<<16#F5, R/binary>>) -> {true, R};
value(<<16#F6, R/binary>>) -> {null, R}.

arg(I, R) when I < 24 -> {I, R};
arg(24, <<N:8, R/binary>>) -> {N, R};
arg(25, <<N:16, R/binary>>) -> {N, R};
arg(26, <<N:32, R/binary>>) -> {N, R};
arg(27, <<N:64, R/binary>>) -> {N, R}.

items(0, R, Acc) -> {lists:reverse(Acc), R};
items(N, R, Acc) -> {V, R1} = value(R), items(N - 1, R1, [V | Acc]).

pairs(0, R, Acc) -> {Acc, R};
pairs(N, R, Acc) ->
    {K, R1} = value(R),
    {V, R2} = value(R1),
    pairs(N - 1, R2, Acc#{K => V}).
