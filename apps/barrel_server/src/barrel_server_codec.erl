%%%-------------------------------------------------------------------
%%% @doc Request and response bodies as JSON or CBOR.
%%%
%%% A client sends CBOR (`content-type: application/cbor') when a body
%%% holds binaries JSON cannot carry, such as module bytes, and asks for
%%% CBOR back with `accept: application/cbor'. Used by the replication
%%% wire and the design routes.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_server_codec).

-export([decode_body/2, content_type/1, request_cbor/1, accepts_cbor/1, encode_resp/2]).

%% @doc A request body by its content type: CBOR or JSON, a map.
-spec decode_body(binary(), binary()) -> {ok, map()} | {error, bad_cbor | bad_json}.
decode_body(_ContentType, <<>>) -> {ok, #{}};
decode_body(<<"application/cbor", _/binary>>, Bin) ->
    try barrel_docdb_codec_cbor:decode_cbor(Bin) of
        #{} = Body -> {ok, Body};
        _ -> {error, bad_cbor}
    catch _:_ -> {error, bad_cbor}
    end;
decode_body(_ContentType, Bin) ->
    try {ok, json:decode(Bin)}
    catch _:_ -> {error, bad_json}
    end.

%% @doc The request's content type as authenticated (the signed value on
%% a signed request), lowercased.
-spec content_type(term()) -> binary().
content_type(Req) ->
    case barrel_server_auth:header(<<"content-type">>, Req) of
        undefined -> <<>>;
        CT -> string:lowercase(CT)
    end.

-spec request_cbor(term()) -> boolean().
request_cbor(Req) ->
    case content_type(Req) of
        <<"application/cbor", _/binary>> -> true;
        _ -> false
    end.

-spec accepts_cbor(term()) -> boolean().
accepts_cbor(Req) ->
    Accept = string:lowercase(livery_req:header(<<"accept">>, Req, <<>>)),
    binary:match(Accept, <<"application/cbor">>) =/= nomatch.

%% @doc A body for a client: CBOR when it accepts it, else JSON, or
%% `not_acceptable' for a term JSON cannot carry.
-spec encode_resp(boolean(), term()) -> {binary(), binary()} | not_acceptable.
encode_resp(true, Term) ->
    {<<"application/cbor">>, barrel_docdb_codec_cbor:encode_wire(Term)};
encode_resp(false, Term) ->
    try json:encode(Term) of
        Json -> {<<"application/json">>, Json}
    catch
        error:_ -> not_acceptable
    end.
