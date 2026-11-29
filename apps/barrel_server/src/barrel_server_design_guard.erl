%%%-------------------------------------------------------------------
%%% @doc Protected design state: one rule set for every write path.
%%%
%%% barrel_design keeps two kinds of records in a database: its catalog,
%%% as local documents whose ids start with `barrel_design/' (each
%%% node's installed designs and accepted marks, never replicated), and
%%% publication statements, as documents whose ids start with
%%% `barrel_design:'. The same id bytes name different records in the
%%% two namespaces, so every check names its namespace, `doc' or
%%% `local'. Rules, first match wins:
%%% <ol>
%%% <li>A write to a `local' id under `barrel_design/' is refused for
%%%     every principal in every mode, global bearer, signed and mTLS
%%%     included, on an open server too, whatever
%%%     `allow_unauthenticated_management' says: 403
%%%     `reserved_for_design_service'. Only the design service writes
%%%     them.</li>
%%% <li>A write to a `doc' id under `barrel_design:' needs `admin' on the
%%%     database from a capability principal; global principals may; an
%%%     open server refuses it (403 `auth_required') unless barrel_server's
%%%     `designs => #{allow_unauthenticated_management => true}'.</li>
%%% <li>Everything else is unchanged.</li>
%%% </ol>
%%% The middleware applies them to the path-addressed routes; the
%%% `_bulk_docs' handler and the MCP document tools call check/4.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_server_design_guard).
-behaviour(livery_middleware).

-export([check/4, principal/1, call/3, deny/1, allow_unauthenticated/0]).

-type principal() :: global | {capability, binary()} | {mcp, map()} | open.
-type namespace() :: doc | local.
-export_type([principal/0, namespace/0]).

%% @doc The rule set. `Op' is `write' for a put or a delete.
-spec check(principal(), binary(), {namespace(), binary()}, write) ->
    ok | {error, 403, atom()}.
check(_Principal, _Db, {local, <<"barrel_design/", _/binary>>}, write) ->
    {error, 403, reserved_for_design_service};
check(Principal, Db, {doc, <<"barrel_design:", _/binary>>}, write) ->
    statement_write(Principal, Db);
check(_Principal, _Db, _Id, _Op) ->
    ok.

statement_write(global, _Db) ->
    ok;
statement_write({capability, Token}, Db) ->
    case barrel_caps:verify(Token, Db, admin) of
        {ok, _} -> ok;
        {error, _} -> {error, 403, forbidden}
    end;
statement_write({mcp, Ctx}, Db) ->
    case open_server() of
        true -> statement_write(open, Db);
        false ->
            case barrel_server_mcp_auth:allow(Ctx, Db, admin) of
                ok -> ok;
                {error, _} -> {error, 403, forbidden}
            end
    end;
statement_write(open, _Db) ->
    case allow_unauthenticated() of
        true -> ok;
        false -> {error, 403, auth_required}
    end.

%% @doc Who sent the request, for check/4.
-spec principal(term()) -> principal().
principal(Req) ->
    case open_server() of
        true -> open;
        false ->
            case livery_ext:bearer_token(Req) of
                <<"bsp_", _/binary>> = Token -> {capability, Token};
                _ -> global
            end
    end.

open_server() ->
    barrel_server_auth:state_from_env() =:= undefined.

-spec allow_unauthenticated() -> boolean().
allow_unauthenticated() ->
    case application:get_env(barrel_server, designs, #{}) of
        #{allow_unauthenticated_management := true} -> true;
        _ -> false
    end.

%% @doc The JSON answer for a refusal.
-spec deny(atom()) -> term().
deny(Reason) ->
    livery_resp:new(403, [{<<"content-type">>, <<"application/json">>}],
                    {full, json:encode(#{error => atom_to_binary(Reason)})}).

%% Installed in every mode, after auth: path-addressed writes.
call(Req, Next, _State) ->
    case target(livery_req:method(Req), livery_req:path(Req)) of
        {Db, Target} ->
            case check(principal(Req), Db, Target, write) of
                ok -> Next(Req);
                {error, 403, Reason} -> deny(Reason)
            end;
        none ->
            Next(Req)
    end.

%% The namespace and id a write route names.
target(Method, Path) when Method =:= <<"PUT">>; Method =:= <<"DELETE">> ->
    case binary:split(Path, <<"/">>, [global]) of
        [<<>>, <<"db">>, Db, <<"doc">>, Id | _] -> {dec(Db), {doc, dec(Id)}};
        [<<>>, <<"db">>, Db, <<"_sync">>, Kind, Id | _]
          when Kind =:= <<"doc">>; Kind =:= <<"state">>; Kind =:= <<"repair">>;
               Kind =:= <<"att">> ->
            {dec(Db), {doc, dec(Id)}};
        [<<>>, <<"db">>, Db, <<"_sync">>, <<"local">> | IdParts] when IdParts =/= [] ->
            %% local ids may hold `/' (barrel_design/design/x)
            {dec(Db), {local, dec(iolist_to_binary(lists:join(<<"/">>, IdParts)))}};
        _ -> none
    end;
target(_Method, _Path) ->
    none.

dec(Seg) -> uri_string:percent_decode(Seg).
