%% @doc One process decides every database path claim and every
%% reserved path, so a reservation and a database never share a
%% directory, whichever comes first.
%%
%% A claim covers a resolved database path (`DataDir/Name'): a running
%% database, an operation in progress (create, restore, branch, delete)
%% or a closed database with a remembered `data_dir'. A reservation is a
%% directory no database may use, held by a process or listed in the
%% `reserved_paths' app env. Paths overlap when one equals or contains
%% the other, compared by components after normalization; links are not
%% resolved.
%%
%% After a restart the registry rebuilds its claims: running databases
%% claim again when they see it go down, closed ones are loaded from the
%% system database, and reservations wait until both are done. Claims
%% held by operations are not rebuilt; check/1 tells an operation its
%% claim was lost.
-module(barrel_docdb_paths).
-behaviour(gen_server).

-export([start_link/0, claim/2, release/1, check/1, remember/2, forget/1,
         reserve/1, unreserve/1, reservation/1, info/0, normalize/1, overlaps/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-type path() :: [binary()].
-export_type([path/0]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc Claim `Path' for the calling process until it exits or releases.
%% Claiming again a path the process already holds under the same label
%% returns the same claim.
-spec claim(file:filename_all(), term()) ->
    {ok, reference()} | {error, {reserved_path, string()}}.
claim(Path, Label) ->
    gen_server:call(?MODULE, {claim, normalize(Path), Label, self()}, infinity).

-spec release(reference()) -> ok.
release(Ref) ->
    gen_server:call(?MODULE, {release, Ref}, infinity).

%% @doc `ok' while the claim is held; an error once the registry
%% restarted and lost it.
-spec check(reference()) -> ok | {error, paths_registry_restarted}.
check(Ref) ->
    gen_server:call(?MODULE, {check, Ref}, infinity).

%% @doc A closed database's remembered path, claimed until forgotten.
-spec remember(binary(), file:filename_all()) -> ok.
remember(Name, Path) ->
    gen_server:call(?MODULE, {remember, Name, normalize(Path)}, infinity).

-spec forget(binary()) -> ok.
forget(Name) ->
    gen_server:call(?MODULE, {forget, Name}, infinity).

%% @doc Reserve `Path' for the calling process until it exits.
-spec reserve(file:filename_all()) -> ok | {error, {path_in_use, term()}}.
reserve(Path) ->
    gen_server:call(?MODULE, {reserve, normalize(Path), self()}, infinity).

-spec unreserve(file:filename_all()) -> ok.
unreserve(Path) ->
    gen_server:call(?MODULE, {unreserve, normalize(Path), self()}, infinity).

%% @doc Who holds a reservation of exactly `Path' here: a process, the
%% `reserved_paths' app env, or nobody.
-spec reservation(file:filename_all()) -> {ok, pid()} | static | none.
reservation(Path) ->
    gen_server:call(?MODULE, {reservation, normalize(Path)}, 5000).

-spec info() -> map().
info() ->
    gen_server:call(?MODULE, info, infinity).

%% @doc Absolute path as components, without `.' or `..'.
-spec normalize(file:filename_all()) -> path().
normalize(Path) ->
    Abs = unicode:characters_to_binary(filename:absname(Path)),
    lists:reverse(lists:foldl(fun(<<".">>, Acc) -> Acc;
                                 (<<"..">>, [Root]) -> [Root];
                                 (<<"..">>, [_ | Acc]) -> Acc;
                                 (C, Acc) -> [C | Acc]
                              end, [], filename:split(Abs))).

-spec overlaps(path(), path()) -> boolean().
overlaps(A, B) ->
    lists:prefix(A, B) orelse lists:prefix(B, A).

%%====================================================================
%% gen_server
%%====================================================================

init([]) ->
    process_flag(trap_exit, true),
    DataDir = normalize(application:get_env(barrel_docdb, data_dir, "/tmp/barrel_data")),
    Static = [normalize(P) || P <- application:get_env(barrel_docdb, reserved_paths, [])],
    case [P || P <- Static, overlaps(P, DataDir)] of
        [] ->
            S = #{data_dir => DataDir, static => Static, reserved => #{}, claims => #{},
                  closed => #{}, forgotten => #{}, closed_state => unloaded,
                  pending => #{}, waiting => [], loader => undefined},
            {ok, list_writers(S)};
        [Bad | _] ->
            {stop, {reserved_path_in_data_dir, to_string(Bad)}}
    end.

%% A restart finds databases already running: each claims again when it
%% sees this process go down, and reservations wait for all of them.
list_writers(S) ->
    case whereis(barrel_db_sup) of
        undefined ->
            S;
        _ ->
            Self = self(),
            spawn_link(fun() -> Self ! {writers, running_writers()} end),
            S#{pending := listing}
    end.

running_writers() ->
    try supervisor:which_children(barrel_db_sup) of
        Children ->
            [W || {_, Sup, _, _} <- Children, is_pid(Sup),
                  {ok, W} <- [barrel_db_instance_sup:writer(Sup)]]
    catch
        exit:_ -> []
    end.

handle_call({claim, Path, Label, Pid}, _From, #{claims := Claims} = S) ->
    case [R || {R, {P, L, O}} <- maps:to_list(Claims), P =:= Path, L =:= Label, O =:= Pid] of
        [Ref | _] ->
            %% a retry after a timed-out call that was granted late
            {reply, {ok, Ref}, S};
        [] ->
            case reserved_by(Path, S) of
                none ->
                    Ref = erlang:monitor(process, Pid),
                    #{pending := Pending} = S,
                    S1 = S#{claims := Claims#{Ref => {Path, Label, Pid}},
                            pending := settle(Pid, Pending)},
                    {reply, {ok, Ref}, serve_waiting(S1)};
                Root ->
                    %% a refused writer stays pending until it exits
                    {reply, {error, {reserved_path, to_string(Root)}}, S}
            end
    end;
handle_call({release, Ref}, _From, #{claims := Claims} = S) ->
    erlang:demonitor(Ref, [flush]),
    {reply, ok, S#{claims := maps:remove(Ref, Claims)}};
handle_call({check, Ref}, _From, #{claims := Claims} = S) ->
    case maps:is_key(Ref, Claims) of
        true -> {reply, ok, S};
        false -> {reply, {error, paths_registry_restarted}, S}
    end;
handle_call({remember, Name, Path}, _From, #{closed := Closed, forgotten := F} = S) ->
    {reply, ok, S#{closed := Closed#{Name => Path}, forgotten := maps:remove(Name, F)}};
handle_call({forget, Name}, _From, #{closed := Closed, forgotten := F} = S) ->
    %% only a load already running can bring the name back; one started
    %% later reads a system database that no longer has it
    F1 = case maps:get(closed_state, S) of
        loading -> F#{Name => true};
        _ -> F
    end,
    {reply, ok, S#{closed := maps:remove(Name, Closed), forgotten := F1}};
handle_call({reserve, Path, Pid}, From, S) ->
    handle_call({reserve, Path, Pid, none}, From, S);
handle_call({reserve, Path, Pid, Req}, From, S) ->
    S1 = load_closed(S),
    case ready(S1) of
        true ->
            {Reply, S2} = do_reserve(Path, Pid, Req, S1),
            {reply, Reply, S2};
        false -> {noreply, S1#{waiting := maps:get(waiting, S1) ++ [{From, Path, Pid, Req}]}}
    end;
handle_call({reservation, Path}, _From, #{static := Static, reserved := Res} = S) ->
    Reply = case {lists:member(Path, Static), maps:find(Path, Res)} of
        {true, _} -> static;
        {false, {ok, {Pid, _, _}}} -> {ok, Pid};
        {false, error} -> none
    end,
    {reply, Reply, S};
handle_call({unreserve, Path, Pid}, _From, #{reserved := Res} = S) ->
    case maps:find(Path, Res) of
        {ok, {Pid, Ref, _}} ->
            erlang:demonitor(Ref, [flush]),
            {reply, ok, S#{reserved := maps:remove(Path, Res)}};
        _ ->
            {reply, ok, S}
    end;
handle_call(info, _From, S) ->
    #{reserved := Res, static := Static, claims := Claims, closed := Closed} = S,
    {reply, #{reserved => [to_string(P) || P <- Static ++ maps:keys(Res)],
              claims => [{to_string(P), L} || {P, L, _} <- maps:values(Claims)],
              closed => maps:map(fun(_, P) -> to_string(P) end, Closed),
              ready => ready(S)}, S}.

%% A reservation request whose caller timed out: drop it if it still
%% waits, release it if it was granted under that request.
handle_cast({cancel, Req, Pid}, #{waiting := Waiting, reserved := Res} = S) ->
    Waiting1 = [W || {_, _, P, R} = W <- Waiting, not (R =:= Req andalso P =:= Pid)],
    Res1 = maps:filter(fun(_, {P, Ref, R}) when R =:= Req, P =:= Pid ->
                               erlang:demonitor(Ref, [flush]), false;
                          (_, _) -> true
                       end, Res),
    {noreply, S#{waiting := Waiting1, reserved := Res1}};
handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({'DOWN', Ref, process, Pid, _}, S) ->
    #{claims := Claims, reserved := Res, pending := Pending} = S,
    Res1 = maps:filter(fun(_, {_, R, _}) -> R =/= Ref end, Res),
    Pending1 = case Pending of
        listing -> listing;
        _ -> maps:remove(Pid, Pending)
    end,
    {noreply, serve_waiting(S#{claims := maps:remove(Ref, Claims), reserved := Res1,
                               pending := Pending1})};
handle_info({writers, Pids}, #{claims := Claims} = S) ->
    Claimed = [P || {_, _, P} <- maps:values(Claims)],
    Pending = maps:from_list([{P, erlang:monitor(process, P)}
                              || P <- Pids, not lists:member(P, Claimed)]),
    {noreply, serve_waiting(S#{pending := Pending})};
handle_info({closed_dirs, Dirs}, #{closed := Closed, forgotten := F} = S) ->
    Loaded = maps:from_list([{N, normalize(P)} || {N, P} <- Dirs, not maps:is_key(N, F)]),
    {noreply, serve_waiting(S#{closed := maps:merge(Loaded, Closed), forgotten := #{},
                               closed_state := loaded, loader := undefined})};
handle_info({'EXIT', _Pid, normal}, S) ->
    {noreply, S};
handle_info({'EXIT', Pid, Reason}, #{loader := Pid} = S) ->
    {stop, {closed_dirs_loader, Reason}, S};
handle_info(_Info, S) ->
    {noreply, S}.

%%====================================================================
%% Internal
%%====================================================================

settle(_Pid, listing) -> listing;
settle(Pid, Pending) ->
    case maps:take(Pid, Pending) of
        {MRef, Rest} -> erlang:demonitor(MRef, [flush]), Rest;
        error -> Pending
    end.

%% Remembered paths are read once, at the first reservation: reading
%% them may open the system database, whose own claim is served here.
load_closed(#{closed_state := unloaded} = S) ->
    Self = self(),
    Pid = spawn_link(fun() -> Self ! {closed_dirs, barrel_docdb:remembered_db_dirs()} end),
    S#{closed_state := loading, loader := Pid};
load_closed(S) ->
    S.

ready(#{closed_state := loaded, pending := Pending}) when is_map(Pending) ->
    map_size(Pending) =:= 0;
ready(_) ->
    false.

serve_waiting(#{waiting := []} = S) ->
    S;
serve_waiting(#{waiting := Waiting} = S) ->
    case ready(S) of
        true ->
            lists:foldl(fun({From, Path, Pid, Req}, Acc) ->
                                {Reply, Acc1} = do_reserve(Path, Pid, Req, Acc),
                                gen_server:reply(From, Reply),
                                Acc1
                        end, S#{waiting := []}, Waiting);
        false ->
            S
    end.

do_reserve(Path, Pid, Req, #{data_dir := DataDir, claims := Claims, closed := Closed,
                             reserved := Res, static := Static} = S) ->
    %% reserving again a path this process or the app env already holds
    Mine = case maps:find(Path, Res) of
        {ok, {Pid, _, _}} -> true;
        _ -> lists:member(Path, Static)
    end,
    InUse = [{db_data_dir, to_string(DataDir)} || overlaps(Path, DataDir)]
        ++ [L || {P, L, _} <- maps:values(Claims), overlaps(Path, P)]
        ++ [{closed_db, N} || {N, P} <- maps:to_list(Closed), overlaps(Path, P)]
        ++ [{reserved, to_string(P)} || P <- Static ++ maps:keys(Res), overlaps(Path, P),
                                         not (Mine andalso P =:= Path)],
    case {InUse, Mine} of
        {[], true} ->
            {ok, S};
        {[], false} ->
            Ref = erlang:monitor(process, Pid),
            {ok, S#{reserved := Res#{Path => {Pid, Ref, Req}}}};
        {[What | _], _} ->
            {{error, {path_in_use, What}}, S}
    end.

reserved_by(Path, #{static := Static, reserved := Res}) ->
    case [P || P <- Static ++ maps:keys(Res), overlaps(Path, P)] of
        [] -> none;
        [Root | _] -> Root
    end.

to_string(Path) ->
    unicode:characters_to_list(filename:join(Path)).
