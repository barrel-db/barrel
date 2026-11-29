%% @doc Requests to the path registry whose result is tied to the
%% registry process that granted it.
%%
%% The caller monitors the registry pid before calling that same pid, so
%% a `'DOWN'' for the returned watch means the claim or reservation is
%% gone. On a refusal or a failed call the monitor is removed before
%% returning. A claim that times out is kept if it was granted late: a
%% claim is idempotent per process and path, so the caller's next
%% attempt gets it back, and it goes when the caller exits. A
%% reservation that times out is cancelled, since its caller then
%% believes it holds nothing.
-module(barrel_docdb_paths_client).

-export([claim_watched/3, release_watched/2, reserve_watched/2, unreserve_watched/2]).

-define(REGISTRY, barrel_docdb_paths).

-spec claim_watched(file:filename_all(), term(), timeout()) ->
    {ok, reference(), reference()} | {error, {reserved_path, string()}}
    | {error, registry_unavailable}.
claim_watched(Path, Label, Timeout) ->
    Msg = {claim, barrel_docdb_paths:normalize(Path), Label, self()},
    case call_watched(Msg, Timeout) of
        {{ok, Ref}, Watch} -> {ok, Ref, Watch};
        {{error, _} = Error, _} -> Error
    end.

-spec release_watched(reference(), reference()) -> ok.
release_watched(Ref, Watch) ->
    _ = try barrel_docdb_paths:release(Ref) catch exit:_ -> ok end,
    true = erlang:demonitor(Watch, [flush]),
    ok.

-spec reserve_watched(file:filename_all(), timeout()) ->
    {ok, reference()} | {error, {path_in_use, term()}} | {error, registry_unavailable}.
reserve_watched(Path, Timeout) ->
    Req = make_ref(),
    Msg = {reserve, barrel_docdb_paths:normalize(Path), self(), Req},
    case call_watched(Msg, Timeout, Req) of
        {ok, Watch} -> {ok, Watch};
        {{error, _} = Error, _} -> Error
    end.

-spec unreserve_watched(file:filename_all(), reference()) -> ok.
unreserve_watched(Path, Watch) ->
    _ = try barrel_docdb_paths:unreserve(Path) catch exit:_ -> ok end,
    true = erlang:demonitor(Watch, [flush]),
    ok.

%% Monitor first, then call the monitored pid.
call_watched(Msg, Timeout) ->
    call_watched(Msg, Timeout, none).

call_watched(Msg, Timeout, Req) ->
    case whereis(?REGISTRY) of
        undefined ->
            {{error, registry_unavailable}, none};
        Registry ->
            Watch = erlang:monitor(process, Registry),
            try gen_server:call(Registry, Msg, Timeout) of
                {error, _} = Error ->
                    true = erlang:demonitor(Watch, [flush]),
                    {Error, none};
                Reply ->
                    {Reply, Watch}
            catch
                exit:{timeout, _} ->
                    _ = Req =/= none andalso gen_server:cast(Registry, {cancel, Req, self()}),
                    true = erlang:demonitor(Watch, [flush]),
                    {{error, registry_unavailable}, none};
                exit:_ ->
                    true = erlang:demonitor(Watch, [flush]),
                    {{error, registry_unavailable}, none}
            end
    end.
