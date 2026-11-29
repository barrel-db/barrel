%%%-------------------------------------------------------------------
%%% @doc Bearer-token auth for the whole REST API.
%%%
%%% Two kinds of bearer. Global tokens come from
%%% `{barrel_server, auth, #{tokens => [Bin]}}' (or `#{token => Bin}';
%%% a LIST makes rotation possible) and open every route. Capability
%%% tokens (`bsp_...', issued by barrel_caps for one space)
%%% authenticate the agent-layer routes (`/spaces', `/handoffs'; the
%%% handlers enforce per-route rights via barrel_server_caps) and,
%%% scoped to their granted space, the `/db/:db' surface: the
%%% classifier below maps method+path to a required right (pull ops
%%% read, writes and push write) and barrel_caps:verify/3 checks the
%%% db IS the granted space. Everything unmapped answers 403
%%% (fail closed: new routes must be classified consciously); dead or
%%% wrong tokens answer 401. Unconfigured = the middleware is not
%%% installed and the server stays open. When installed, every route
%%% except `/health' (probes carry no secrets) requires
%%% `Authorization: Bearer <token>'.
%%%
%%% Global-token comparison is constant time: both sides are SHA-256
%%% hashed (fixed length, no length oracle) and compared with
%%% crypto:hash_equals/2.
%%%
%%% Decision order. A request presenting a signature is judged by it
%%% alone and its body must hash to the signed content hash. Otherwise a
%%% presented Authorization credential is judged alone: a capability
%%% token, else a global bearer; a failing one, or a scheme not
%%% understood, is a 401 (or the token's 403). mTLS applies only to
%%% requests with no Authorization header at all.
%%% A signed request reaches its handler with the headers its signature
%%% covers in the request meta; handlers read them through header/2.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_server_auth).
-behaviour(livery_middleware).

-export([state_from_env/0, hashes/0, member_authorizer/1, is_global/1]).
-export([header/2]).
-export([call/3]).

%% Request meta key holding the signature-covered header values.
-define(SIGNED_META, barrel_signed_headers).

%% @doc Middleware state from the app env; undefined = no auth.
%%
%% A config WITHOUT an `accept' key is legacy and behaves exactly as
%% before (bearer only; empty/invalid = open). A config WITH `accept'
%% opts into the multi-method system (bearer | signed | mtls) and is
%% always installed (fail-closed on misconfiguration).
-spec state_from_env() -> map() | undefined.
state_from_env() ->
    case application:get_env(barrel_server, auth, undefined) of
        undefined ->
            undefined;
        Cfg when is_map(Cfg) ->
            case maps:is_key(accept, Cfg) of
                false -> legacy_state(Cfg);
                true -> multi_state(Cfg)
            end;
        Other ->
            logger:warning("ignoring invalid barrel_server auth config: ~p",
                           [Other]),
            undefined
    end.

%% Legacy bearer-only config: byte-for-byte the previous behavior.
legacy_state(#{tokens := Tokens}) when is_list(Tokens), Tokens =/= [] ->
    base_state([crypto:hash(sha256, T) || T <- Tokens], #{}, [bearer],
               300000, false);
legacy_state(#{token := Token}) when is_binary(Token) ->
    base_state([crypto:hash(sha256, Token)], #{}, [bearer], 300000, false);
legacy_state(Other) ->
    logger:warning("ignoring invalid barrel_server auth config: ~p", [Other]),
    undefined.

%% New-style config: accept => [bearer|signed|mtls], optional signers,
%% skew, and `require_nonce' (reject v1 signed requests once every client
%% sends v2). Unknown accept methods are dropped; an empty accept locks
%% the server (every request 401s) rather than falling open.
multi_state(Cfg) ->
    Accept0 = [M || M <- maps:get(accept, Cfg, [bearer]),
                    lists:member(M, [bearer, signed, mtls])],
    Accept = drop_ungated_mtls(Accept0),
    Hashes = token_hashes(Cfg),
    Signers = maps:get(signers, Cfg, #{}),
    SkewMs = maps:get(skew_ms, Cfg, 300000),
    RequireNonce = maps:get(require_nonce, Cfg, false) =:= true,
    base_state(Hashes, Signers, Accept, SkewMs, RequireNonce).

%% mtls_ok trusts that a TLS connection carries a verified client cert,
%% which only holds when the listener actually gates on it. If mtls is
%% accepted but the tls env does not set `verify => verify_peer', drop mtls
%% from the accepted set (fail closed) so a certless client is never
%% authenticated as a trusted peer by a config gap.
drop_ungated_mtls(Accept) ->
    case lists:member(mtls, Accept) andalso not mtls_gate_configured() of
        true ->
            logger:warning("barrel_server: auth accepts mtls but tls has no "
                           "verify_peer; disabling mtls auth"),
            Accept -- [mtls];
        false ->
            Accept
    end.

mtls_gate_configured() ->
    case application:get_env(barrel_server, tls, undefined) of
        #{verify := verify_peer} -> true;
        _ -> false
    end.

token_hashes(#{tokens := Tokens}) when is_list(Tokens) ->
    [crypto:hash(sha256, T) || T <- Tokens];
token_hashes(#{token := Token}) when is_binary(Token) ->
    [crypto:hash(sha256, Token)];
token_hashes(_) ->
    [].

base_state(Hashes, Signers, Accept, SkewMs, RequireNonce) ->
    #{hashes => Hashes, signers => Signers,
      accept => Accept, skew_ms => SkewMs,
      require_nonce => RequireNonce}.

%% @doc The configured token hashes (undefined = open server). The
%% MCP auth provider checks server bearers against the same set.
-spec hashes() -> [binary()] | undefined.
hashes() ->
    case state_from_env() of
        undefined -> undefined;
        #{hashes := []} -> undefined;
        #{hashes := Hashes} -> Hashes
    end.

call(Req, Next, State) ->
    case livery_req:path(Req) of
        <<"/health">> ->
            Next(Req);
        <<"/ready">> ->
            Next(Req);
        <<"/mcp">> ->
            %% the MCP endpoint authenticates through its own provider
            %% (barrel_server_mcp_auth), which covers the same server
            %% tokens plus capability tokens
            Next(Req);
        Path ->
            case presented_signature(Req) of
                {ok, Auth} ->
                    signed_only(Req, Next, Auth, State);
                none ->
                    unsigned(Req, Next, Path, State)
            end
    end.

%% A request presenting a signature is judged by it alone: a failed
%% signature is never rescued by a bearer token or a client certificate.
signed_only(Req, Next, Auth, #{accept := Accept} = State) ->
    case lists:member(signed, Accept) of
        true ->
            case try_signed(Req, Auth, State) of
                {ok, Req2} -> signed_body(Req2, Next);
                {error, Reason} -> unauthorized(Reason)
            end;
        false ->
            unauthorized()
    end.

%% A presented credential is judged alone: capability token (bsp_...,
%% independent of `accept'), else a global bearer. mTLS only without one.
unsigned(Req, Next, Path, State) ->
    case presented(Req) of
        none -> transport(Req, Next, State);
        {bearer, <<"bsp_", _/binary>> = Token} ->
            capability(Req, Next, Token, Path);
        {bearer, _Token} -> global_bearer(Req, Next, State);
        unknown -> unauthorized()
    end.

%% No Authorization header at all, a bearer, or a scheme not understood.
presented(Req) ->
    case livery_req:header(<<"authorization">>, Req, undefined) of
        undefined ->
            none;
        _Value ->
            case livery_ext:bearer_token(Req) of
                Token when is_binary(Token) -> {bearer, Token};
                undefined -> unknown
            end
    end.

global_bearer(Req, Next, #{accept := Accept} = State) ->
    case lists:member(bearer, Accept) andalso try_bearer(Req, State) of
        true -> Next(Req);
        false -> unauthorized()
    end.

transport(Req, Next, #{accept := Accept}) ->
    case lists:member(mtls, Accept) andalso mtls_ok(Req) of
        true -> Next(Req);
        false -> unauthorized()
    end.

%% The first Authorization value using the Signature scheme, whatever
%% other Authorization headers the request carries.
presented_signature(Req) ->
    Values = [V || {<<"authorization">>, V} <- livery_req:headers(Req)],
    case [V || V <- Values, is_signature(V)] of
        [Auth | _] -> {ok, Auth};
        [] -> none
    end.

is_signature(<<Scheme:10/binary, _/binary>>) ->
    string:lowercase(Scheme) =:= <<"signature ">>;
is_signature(_Value) ->
    false.

%% @doc A request header as authenticated: on a signed request only the
%% values its signature covers (absent otherwise), else the raw header
%% (bearer, mTLS, open server: integrity comes from HTTPS).
-spec header(binary(), term()) -> binary() | undefined.
header(Name, Req) ->
    case livery_req:meta(?SIGNED_META, Req) of
        undefined ->
            livery_req:header(Name, Req, undefined);
        Signed ->
            case lists:member(Name, barrel_sync_sig:signed_headers()) of
                true -> maps:get(Name, Signed, undefined);
                false -> livery_req:header(Name, Req, undefined)
            end
    end.

%% Ed25519 signed request: verify the signature, then consume it against
%% the replay cache. Any failure (malformed header, unknown key, bad
%% signature, stale timestamp, replay, or cache down) is a 401.
try_signed(Req, Auth, #{signers := Signers, skew_ms := SkewMs} = State) ->
    Picked = barrel_sync_sig:pick_headers(livery_req:headers(Req)),
    case {barrel_sync_sig:parse_auth(Auth), Picked} of
        {{ok, #{key_id := KeyId, ts := Ts, sig := Sig} = Parsed},
         {ok, Headers}} ->
            Method = livery_req:method(Req),
            Path = livery_req:path(Req),
            %% raw query bytes as sent: part of the v2 signed target
            Query = livery_req:query(Req),
            ContentHash = livery_req:header(<<"x-barrel-content-sha256">>,
                                            Req, <<>>),
            Opts = #{skew_ms => SkewMs,
                     require_nonce => maps:get(require_nonce, State, false)},
            case barrel_sync_sig:verify(Method, Path, Query, ContentHash,
                                          Headers, Parsed, Signers, Opts) of
                ok ->
                    case covered(Parsed, Method, Path, Headers) of
                        {ok, Trusted} ->
                            log_v1(Parsed, KeyId),
                            %% Ed25519 is deterministic and the nonce is
                            %% inside the signed string: the sig keys replays
                            case barrel_server_sig_cache:check_and_insert(
                                     {KeyId, Ts, Sig}, 2 * SkewMs) of
                                ok ->
                                    {ok, livery_req:set_meta(?SIGNED_META,
                                                             Trusted, Req)};
                                _ ->
                                    {error, unauthorized}
                            end;
                        {error, _} = Refused ->
                            Refused
                    end;
                {error, _} ->
                    {error, unauthorized}
            end;
        _ ->
            {error, unauthorized}
    end.

%% The body of a signed request must hash to its signed
%% `x-barrel-content-sha256' before any handler runs. The replication
%% attachment upload streams instead: its writer checks the same hash as
%% the content address and aborts the staged upload on a mismatch.
signed_body(Req, Next) ->
    Declared = livery_req:header(<<"x-barrel-content-sha256">>, Req,
                                 undefined),
    case streamed_upload(livery_req:method(Req), livery_req:path(Req)) of
        true when Declared =:= undefined ->
            unauthorized(content_hash_mismatch);
        true ->
            Next(Req);
        false ->
            case read_body(Req) of
                {ok, Bin} ->
                    case content_hash_matches(Declared, Bin) of
                        true -> Next(livery_req:set_body(body(Bin), Req));
                        false -> unauthorized(content_hash_mismatch)
                    end;
                {error, {limit, max_size}} ->
                    body_error(413, too_large);
                {error, _} ->
                    body_error(400, bad_body)
            end
    end.

%% No declared hash is only valid for an empty body.
content_hash_matches(undefined, Bin) ->
    Bin =:= <<>>;
content_hash_matches(Declared, Bin) ->
    barrel_sync_sig:content_sha256(Bin) =:= Declared.

streamed_upload(<<"PUT">>, Path) ->
    case binary:split(Path, <<"/">>, [global]) of
        [<<>>, <<"db">>, _Db, <<"_sync">>, <<"att">>, _Id, _Name] -> true;
        _ -> false
    end;
streamed_upload(_Method, _Path) ->
    false.

%% Same limits as the handlers' own body reads: a route with a cap of
%% its own (a design install) is read only up to it.
read_body(Req) ->
    Cap = barrel_server_design:body_cap(livery_req:method(Req), livery_req:path(Req)),
    case livery_req:body(Req) of
        empty -> {ok, <<>>};
        {buffered, Io} when is_integer(Cap) ->
            case iolist_size(Io) > Cap of
                true -> {error, {limit, max_size}};
                false -> {ok, iolist_to_binary(Io)}
            end;
        {buffered, Io} -> {ok, iolist_to_binary(Io)};
        {stream, Reader} ->
            Read = case Cap of
                default -> livery_body:read_all(Reader);
                _ -> livery_body:read_all(Reader, 5000, Cap)
            end,
            case Read of
                {ok, Bin, _R2} -> {ok, Bin};
                {error, Reason, _R2} -> {error, Reason}
            end
    end.

body(<<>>) -> empty;
body(Bin) -> {buffered, Bin}.

%% The header values a verified signature vouches for. v3 covers them all.
%% v1/v2 cover none: they may not carry a header that changes a write, nor
%% write attachments; their x-barrel-hlc is ignored and content-type only
%% picks the decoding of a signed body.
covered(#{version := 3}, _Method, _Path, Headers) ->
    {ok, Headers};
covered(_Parsed, Method, Path, Headers) ->
    Writes = maps:without([<<"content-type">>, <<"x-barrel-hlc">>],
                          Headers),
    case map_size(Writes) =:= 0
         andalso not attachment_write(Method, Path) of
        true -> {ok, maps:with([<<"content-type">>], Headers)};
        false -> {error, signature_v3_required}
    end.

attachment_write(Method, Path) when Method =:= <<"PUT">>;
                                    Method =:= <<"DELETE">> ->
    binary:match(Path, <<"/_sync/att/">>) =/= nomatch;
attachment_write(_Method, _Path) ->
    false.

%% v1 (no nonce) acceptances at debug: shows when a fleet has rolled and
%% `require_nonce' can be turned on.
log_v1(#{nonce := _}, _KeyId) ->
    ok;
log_v1(_Parsed, KeyId) ->
    logger:debug("barrel_server: accepted v1 signed request from ~s",
                 [KeyId]).

%% Constant-time global bearer check (bsp_ tokens never reach here).
try_bearer(Req, #{hashes := Hashes}) ->
    case livery_ext:bearer_token(Req) of
        Token when is_binary(Token) ->
            Hash = crypto:hash(sha256, Token),
            lists:any(fun(Expected) -> crypto:hash_equals(Hash, Expected) end,
                      Hashes);
        _ ->
            false
    end.

%% mTLS transport gate: a request that arrived over TLS is authenticated,
%% relying on the listener's `fail_if_no_peer_cert' so arrival implies a
%% verified client cert. This authenticates the CA, not the peer: livery
%% surfaces `tls => #{}' with no certificate details, so per-peer
%% identity and rights come from bearer or signed auth layered on top.
%% H1-TLS and H2 surface the marker (livery 0.8+); H3 does not yet.
mtls_ok(Req) ->
    livery_req:tls(Req) =/= undefined.

%% Capability tokens: agent-layer surface (rights enforced per route
%% in the handlers), or the /db surface scoped to the granted space.
capability(Req, Next, Token, Path) ->
    case capability_scope(Path, livery_req:method(Req)) of
        agent ->
            case live_capability(Token) of
                true -> Next(Req);
                false -> unauthorized()
            end;
        {db, Db, Right} ->
            case barrel_caps:verify(Token, Db, Right) of
                {ok, _} -> Next(Req);
                {error, wrong_space} -> forbidden();
                {error, forbidden} -> forbidden();
                {error, _} -> unauthorized()
            end;
        forbidden ->
            forbidden()
    end.

%% @doc Authorizer for the local members of a federated query: each
%% member db is checked as if the caller had sent `POST /db/:db/query'.
%% Global principals (and open servers) pass; capability tokens need the
%% db to be their space.
-spec member_authorizer(term()) -> fun((binary()) -> ok | {error, term()}).
member_authorizer(Req) ->
    case livery_ext:bearer_token(Req) of
        <<"bsp_", _/binary>> = Token ->
            fun(Db) -> capability_member(Token, Db) end;
        _ ->
            fun(_Db) -> ok end
    end.

%% @doc Whether the caller is a global principal (not a capability
%% token). Requests reaching a handler are already authenticated.
-spec is_global(term()) -> boolean().
is_global(Req) ->
    case livery_ext:bearer_token(Req) of
        <<"bsp_", _/binary>> -> false;
        _ -> true
    end.

capability_member(Token, Db) ->
    case capability_scope(<<"/db/", Db/binary, "/query">>, <<"POST">>) of
        {db, ScopedDb, Right} ->
            case barrel_caps:verify(Token, ScopedDb, Right) of
                {ok, _} -> ok;
                {error, Reason} -> {error, Reason}
            end;
        _ ->
            {error, forbidden}
    end.

%% Method+path to required right. FAIL CLOSED: any /db tail not
%% classified here answers 403 for capability principals, so every
%% route added to barrel_server_http:routes/0 needs a conscious entry.
-spec capability_scope(binary(), binary()) ->
    agent | {db, binary(), barrel_caps:right()} | forbidden.
capability_scope(<<"/spaces", _/binary>>, _Method) ->
    agent;
capability_scope(<<"/handoffs", _/binary>>, _Method) ->
    agent;
%% Contexts: reading cards and federated queries need a live token (each
%% local member is then checked as its own /db query); registering does
%% not accept capability tokens.
capability_scope(<<"/contexts">>, <<"GET">>) ->
    agent;
capability_scope(<<"/contexts/_query">>, <<"POST">>) ->
    agent;
capability_scope(<<"/contexts/", _Id/binary>>, <<"GET">>) ->
    agent;
capability_scope(<<"/contexts", _/binary>>, _Method) ->
    forbidden;
%% Working sets hold local copies and use node credentials: global only.
capability_scope(<<"/worksets", _/binary>>, _Method) ->
    forbidden;
capability_scope(<<"/db/", Rest/binary>>, Method) ->
    {DbSeg, Tail} =
        case binary:split(Rest, <<"/">>) of
            [D] -> {D, <<>>};
            [D, T] -> {D, T}
        end,
    case db_right(Tail, Method) of
        forbidden -> forbidden;
        Right -> {db, uri_string:percent_decode(DbSeg), Right}
    end;
capability_scope(_Path, _Method) ->
    forbidden.

%% Space db lifecycle (create/drop) and timeline (branches are dbs
%% outside the grant's space) stay off-limits to capability tokens.
db_right(<<>>, <<"GET">>) -> read;
db_right(<<"doc/", DocTail/binary>>, Method) ->
    case has_segment(DocTail, <<"att">>) of
        true -> att_right(Method);
        false -> doc_right(DocTail, Method)
    end;
db_right(<<"_history">>, <<"GET">>) -> read;
db_right(<<"_bulk_get">>, <<"POST">>) -> read;
db_right(<<"find">>, <<"POST">>) -> read;
db_right(<<"query">>, <<"GET">>) -> read;
db_right(<<"query">>, <<"POST">>) -> read;
db_right(<<"changes">>, <<"GET">>) -> read;
db_right(<<"search/", _/binary>>, <<"POST">>) -> read;
db_right(<<"_bulk_docs">>, <<"POST">>) -> write;
db_right(<<"vector">>, <<"POST">>) -> write;
db_right(<<"_sync/", SyncTail/binary>>, Method) ->
    sync_right(SyncTail, Method);
db_right(<<"_design">>, <<"GET">>) -> read;
db_right(<<"_design/", DesignTail/binary>>, Method) ->
    design_right(binary:split(DesignTail, <<"/">>, [global]), Method);
db_right(_Tail, _Method) -> forbidden.

%% Reading designs and views needs read; installing, uninstalling and
%% rebuilding need admin.
design_right([_Name], <<"GET">>) -> read;
design_right([_Name], <<"PUT">>) -> admin;
design_right([_Name], <<"DELETE">>) -> admin;
design_right([_Name, <<"_view">>, _View], <<"GET">>) -> read;
design_right([_Name, <<"_view">>, _View, <<"_refresh">>], <<"POST">>) -> read;
design_right([_Name, <<"_view">>, _View, <<"_status">>], <<"GET">>) -> read;
design_right([_Name, <<"_view">>, _View, <<"_rebuild">>], <<"POST">>) -> admin;
design_right(_Tail, _Method) -> forbidden.

doc_right(DocTail, <<"GET">>) when DocTail =/= <<>> -> read;
doc_right(DocTail, <<"PUT">>) ->
    %% only the plain doc PUT; /_versions is read-only
    case has_segment(DocTail, <<"_versions">>) of
        true -> forbidden;
        false when DocTail =/= <<>> -> write;
        false -> forbidden
    end;
doc_right(DocTail, <<"DELETE">>) ->
    case has_segment(DocTail, <<"_versions">>) of
        true -> forbidden;
        false when DocTail =/= <<>> -> write;
        false -> forbidden
    end;
doc_right(_DocTail, _Method) -> forbidden.

att_right(<<"GET">>) -> read;
att_right(<<"PUT">>) -> write;
att_right(<<"DELETE">>) -> write;
att_right(_Method) -> forbidden.

%% The pull leg (incl. client-side checkpoint reads) needs read; the
%% push leg (put_version, checkpoint writes, attachment writes) write.
sync_right(<<"info">>, <<"GET">>) -> read;
sync_right(<<"hlc">>, <<"POST">>) -> read;
sync_right(<<"changes">>, <<"POST">>) -> read;
sync_right(<<"diff">>, <<"POST">>) -> read;
sync_right(<<"doc/", _/binary>>, <<"GET">>) -> read;
sync_right(<<"doc/", _/binary>>, <<"PUT">>) -> write;
sync_right(<<"state/", _/binary>>, <<"GET">>) -> read;
sync_right(<<"state/", _/binary>>, <<"PUT">>) -> write;
sync_right(<<"repair/", _/binary>>, <<"PUT">>) -> write;
sync_right(<<"local/", _/binary>>, <<"GET">>) -> read;
sync_right(<<"local/", _/binary>>, <<"PUT">>) -> write;
sync_right(<<"local/", _/binary>>, <<"DELETE">>) -> write;
sync_right(<<"att_changes">>, <<"GET">>) -> read;
sync_right(<<"att_diff">>, <<"POST">>) -> read;
sync_right(<<"att_list">>, <<"POST">>) -> read;
sync_right(<<"att_state/", _/binary>>, <<"GET">>) -> read;
sync_right(<<"att_flush">>, <<"POST">>) -> write;
sync_right(<<"att/", _/binary>>, <<"GET">>) -> read;
sync_right(<<"att/", _/binary>>, <<"PUT">>) -> write;
sync_right(<<"att/", _/binary>>, <<"DELETE">>) -> write;
sync_right(_Tail, _Method) -> forbidden.

has_segment(Path, Segment) ->
    lists:member(Segment, binary:split(Path, <<"/">>, [global])).

live_capability(Token) ->
    case barrel_caps:auth_context(Token) of
        {ok, _} -> true;
        {error, _} -> false
    end.

unauthorized() ->
    unauthorized(unauthorized).

unauthorized(Reason) ->
    livery_resp:new(
        401,
        [{<<"www-authenticate">>, <<"Bearer">>},
         {<<"content-type">>, <<"application/json">>}],
        {full, json:encode(#{error => atom_to_binary(Reason)})}).

body_error(Status, Reason) ->
    livery_resp:new(
        Status,
        [{<<"content-type">>, <<"application/json">>}],
        {full, json:encode(#{error => atom_to_binary(Reason)})}).

forbidden() ->
    livery_resp:new(
        403,
        [{<<"content-type">>, <<"application/json">>}],
        {full, <<"{\"error\":\"forbidden\"}">>}).
