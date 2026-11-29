%% @doc Registry of the per-database processes.
%%
%% Owns the public table readers use to find a database's store and
%% indexers. Every `discover_ms' it looks at the open databases and
%% starts a process for each one with a catalog entry, a publication
%% record or a directory left under the root. Views therefore follow
%% their databases after a restart, and a database receiving its first
%% design is followed, without anyone querying them. A database seen
%% without any of these is checked again on every poll; one whose
%% process failed waits before the next try.
-module(barrel_design_dbs).
-behaviour(gen_server).

-export([start_link/0, ensure/2, lookup/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(TABLE, barrel_design_dbs).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc The process for Db, started if needed. Mode `install' keeps it
%% running when the database has no design yet.
-spec ensure(binary(), install | restore) -> {ok, pid()} | {error, term()}.
ensure(Db, Mode) ->
    gen_server:call(?MODULE, {ensure, Db, Mode}, 60000).

%% @doc What the database's process published: its store, instance,
%% indexers and designs.
-spec lookup(binary()) -> {ok, map()} | {error, not_found}.
lookup(Db) ->
    %% the table is gone while this process restarts: nothing is served
    try ets:lookup(?TABLE, Db) of
        [{_, Entry}] -> {ok, Entry};
        [] -> {error, not_found}
    catch
        error:badarg -> {error, not_found}
    end.

-spec stop(binary()) -> ok.
stop(Db) ->
    gen_server:call(?MODULE, {stop, Db}, 60000).

init([]) ->
    process_flag(trap_exit, true),
    ?TABLE = ets:new(?TABLE, [named_table, public, set, {read_concurrency, true}]),
    ok = barrel_design_cursor:new_table(),
    self() ! discover,
    {ok, #{pids => #{}, seen => #{}, owners => #{},
           interval => application:get_env(barrel_design, discover_ms, 1000)}}.

handle_call({ensure, Db, Mode}, _From, #{pids := Pids} = S) ->
    %% a process whose exit is not yet handled here is not handed out
    case maps:find(Db, Pids) of
        {ok, Pid} when node(Pid) =:= node() ->
            case is_process_alive(Pid) of
                true -> {reply, {ok, Pid}, S};
                false ->
                    {ok, New} = barrel_design_db:start_link(Db, Mode),
                    {reply, {ok, New}, owned(Db, New, S#{pids := Pids#{Db => New}})}
            end;
        error ->
            {ok, Pid} = barrel_design_db:start_link(Db, Mode),
            {reply, {ok, Pid}, owned(Db, Pid, S#{pids := Pids#{Db => Pid}})}
    end;
handle_call({stop, Db}, _From, #{pids := Pids} = S) ->
    case maps:take(Db, Pids) of
        {Pid, Rest} ->
            ok = gen_server:stop(Pid),
            {reply, ok, S#{pids := Rest}};
        error ->
            {reply, ok, S}
    end.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(discover, #{interval := Interval} = S) ->
    S1 = lists:foldl(fun discover/2, S, barrel_docdb:list_dbs()),
    erlang:send_after(Interval, self(), discover),
    {noreply, S1};
%% Cleanup follows the process that exited, even when ensure/2 already
%% replaced it: its published entry (only if it still names it) and the
%% snapshots it held go, not its replacement's.
handle_info({'EXIT', Pid, Reason}, #{pids := Pids, seen := Seen, owners := Owners} = S) ->
    case maps:take(Pid, Owners) of
        {Db, Owners1} ->
            %% a process that crashed left its snapshots and its store open:
            %% the store's lock would keep its replacement out until every
            %% process that looked the entry up had dropped it
            ok = barrel_design_cursor:release_owner(Pid),
            _ = case ets:lookup(?TABLE, Db) of
                [{Db, #{pid := Pid, store := Store}}] ->
                    true = ets:delete(?TABLE, Db),
                    Store =/= undefined andalso barrel_design_store:close(Store);
                _ ->
                    ok
            end,
            case maps:find(Db, Pids) of
                {ok, Pid} ->
                    Seen1 = case Reason of
                        normal -> maps:remove(Db, Seen);
                        _ -> Seen#{Db => refused(Db, Seen)}
                    end,
                    {noreply, S#{pids := maps:remove(Db, Pids), seen := Seen1,
                                 owners := Owners1}};
                _ ->
                    {noreply, S#{owners := Owners1}}
            end;
        error ->
            {noreply, S}
    end;
handle_info(_Info, S) ->
    {noreply, S}.

discover(<<"_barrel_system">>, S) ->
    S;
discover(Db, #{pids := Pids, seen := Seen} = S) ->
    Now = erlang:monotonic_time(millisecond),
    Retry = case maps:find(Db, Seen) of
        {ok, {refused, Inst, Until, _}} when Now < Until ->
            %% a new instance under the name is tried at once
            barrel_docdb:db_instance_id(Db) =/= {ok, Inst};
        _ ->
            true
    end,
    case not maps:is_key(Db, Pids) andalso Retry andalso follow(Db) of
        true ->
            {ok, Pid} = barrel_design_db:start_link(Db, restore),
            owned(Db, Pid, S#{pids := Pids#{Db => Pid}});
        false ->
            S
    end.

owned(Db, Pid, #{owners := Owners} = S) ->
    S#{owners := Owners#{Pid => Db}}.

%% A database with designs or publication records, or with a directory
%% left under the root, which its process cleans up.
follow(Db) ->
    barrel_design_catalog:has_designs(Db)
        orelse filelib:is_dir(barrel_design_store:db_dir(Db)).

%% A failed process is retried after 1 s, doubling up to a minute.
refused(Db, Seen) ->
    Delay = case maps:find(Db, Seen) of
        {ok, {refused, _, _, D}} -> min(D * 2, 60000);
        _ -> 1000
    end,
    Inst = case barrel_docdb:db_instance_id(Db) of
        {ok, I} -> I;
        _ -> undefined
    end,
    {refused, Inst, erlang:monotonic_time(millisecond) + Delay, Delay}.

%% Stop every database process and wait: each closes its store, which a
%% restart must be able to open again.
terminate(_Reason, #{pids := Pids}) ->
    Refs = [{P, erlang:monitor(process, P)} || P <- maps:values(Pids)],
    [exit(P, shutdown) || {P, _} <- Refs],
    [receive {'DOWN', R, process, P, _} -> ok
     after 30000 -> exit(P, kill)
     end || {P, R} <- Refs],
    ok.
