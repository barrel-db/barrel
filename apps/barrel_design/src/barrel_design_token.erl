%% @doc Continuation tokens: deterministic CBOR fields authenticated with
%% HMAC-SHA256 under a secret drawn when the application starts, so a
%% token is valid only on the node that issued it and only until it
%% restarts, as its cursor is. At most 8 KiB.
-module(barrel_design_token).

-export([init/0, encode/1, decode/1]).

-define(KEY, {?MODULE, secret}).
-define(VERSION, 1).
-define(MAX, 8192).

%% @doc Draw this node's secret; called once at application start.
-spec init() -> ok.
init() ->
    persistent_term:put(?KEY, crypto:strong_rand_bytes(32)).

-spec encode(map()) -> binary().
encode(Fields) ->
    Body = barrel_design_dcbor:encode(Fields),
    Token = <<?VERSION, (mac(Body))/binary, Body/binary>>,
    case byte_size(Token) =< ?MAX of
        true -> Token;
        false -> error({token_too_large, byte_size(Token)})
    end.

-spec decode(term()) -> {ok, map()} | {error, invalid_continuation}.
decode(<<?VERSION, Mac:32/binary, Body/binary>> = Token) when byte_size(Token) =< ?MAX ->
    case crypto:hash_equals(Mac, mac(Body)) of
        true ->
            case barrel_design_dcbor:decode(Body) of
                {ok, Fields} when is_map(Fields) -> {ok, Fields};
                _ -> {error, invalid_continuation}
            end;
        false ->
            {error, invalid_continuation}
    end;
decode(_) ->
    {error, invalid_continuation}.

mac(Body) ->
    crypto:mac(hmac, sha256, persistent_term:get(?KEY), Body).
