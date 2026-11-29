%% @doc Concurrency caps for guest jobs, per node and per database, and
%% the activations allowed to run them.
%%
%% Every guest call runs under a slot: indexing batches, previews and
%% read-time reducers. A slot is held by its caller and bound to the job
%% process the runner spawns, and it lives as long as either: when the
%% caller dies its job is killed, and the slot is freed only once that
%% job is gone, so a cancelled request never frees capacity while its
%% guest still runs. `try_acquire/2' answers `busy' at once; `acquire/2,3'
%% wait until a deadline. A slot names the manager that granted it.
%%
%% An activation is one running life of a design name in a database,
%% owned by that database's process. Slots tagged `{Name, Activation}'
%% are admitted, at acquire and at bind, only while the activation is
%% current and its owner alive. Deactivating it, or its owner's death,
%% kills its bound jobs and answers once they are gone; adopting a
%% database waits for every such drain. Jobs are linked to the manager
%% and listed in a table the supervisor owns: a restarted manager kills
%% the jobs still listed and waits for them before serving anything.
%%
%% `node_jobs' defaults to half the schedulers (at least 1), `db_jobs'
%% to 2. info/0 reports held slots, running jobs and their high-water
%% marks.
-module(barrel_design_slots).
-behaviour(gen_server).

-export([start_link/0, try_acquire/2, acquire/2, acquire/3, bind/2, release/1, with/3,
         info/0, reset_peaks/0, adopt/1, activate/2, deactivate/2, granted_by_live/1,
         jobs_table/0, new_jobs_table/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(JOBS, barrel_design_jobs).

-opaque slot() :: {reference(), pid()}.
-export_type([slot/0]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc The table of bound jobs, `{Job, Db, Tag}', created by the
%% supervisor so it survives this process.
-spec new_jobs_table() -> ok.
new_jobs_table() ->
    ?JOBS = ets:new(?JOBS, [named_table, public, set]),
    ok.

-spec jobs_table() -> atom().
jobs_table() -> ?JOBS.

%% @doc A slot now, or `busy'.
-spec try_acquire(binary(), term()) -> {ok, slot()} | busy | {error, revoked}.
try_acquire(Db, Tag) ->
    call_acquire(Db, Tag).

%% @doc Wait for a slot until `Deadline' (monotonic milliseconds).
-spec acquire(binary(), integer() | infinity) -> {ok, slot()} | {error, timeout}.
acquire(Db, Deadline) ->
    acquire(Db, Deadline, none).

%% @doc acquire/2 for the jobs of one activation, `{Name, Activation}'.
-spec acquire(binary(), integer() | infinity, term()) ->
    {ok, slot()} | {error, timeout} | {error, revoked}.
acquire(Db, Deadline, Tag) ->
    wait_slot(Db, Deadline, Tag, 2).

wait_slot(Db, Deadline, Tag, Pause) ->
    case call_acquire(Db, Tag) of
        {ok, _} = Ok -> Ok;
        {error, revoked} = Revoked -> Revoked;
        busy ->
            case left(Deadline) of
                L when L =< 0 -> {error, timeout};
                L -> timer:sleep(min(Pause, L)), wait_slot(Db, Deadline, Tag, min(Pause * 2, 50))
            end
    end.

%% A manager that is restarting counts as no capacity.
call_acquire(Db, Tag) ->
    try gen_server:call(?MODULE, {acquire, Db, Tag, self()}, infinity)
    catch exit:_ -> busy
    end.

left(infinity) -> 50;
left(Deadline) -> Deadline - erlang:monotonic_time(millisecond).

%% @doc Bind the job process the runner spawned to its slot, at the
%% manager that granted it. `{error, revoked}' when the slot's activation
%% is gone or that manager is: the job must not run.
-spec bind(slot(), pid()) -> ok | {error, revoked}.
bind({Ref, Manager}, Job) ->
    try gen_server:call(Manager, {bind, Ref, Job}, infinity)
    catch exit:_ -> {error, revoked}
    end.

%% @doc Give the slot back; returns once its job, if any, is gone. A slot
%% of a manager that is gone is already free.
-spec release(slot()) -> ok.
release({Ref, Manager}) ->
    case is_process_alive(Manager) of
        false -> ok;
        true ->
            try gen_server:call(Manager, {release, Ref}, infinity)
            catch exit:_ -> ok
            end
    end.

%% @doc Whether the manager that granted the slot still runs: a job that
%% died while it does died for its own reason.
-spec granted_by_live(slot()) -> boolean().
granted_by_live({_Ref, Manager}) ->
    is_process_alive(Manager).

%% @doc Run `Fun(Slot)' under a slot taken before `Deadline'.
-spec with(binary(), integer() | infinity, fun((slot()) -> T)) -> T | {error, timeout}.
with(Db, Deadline, Fun) ->
    case acquire(Db, Deadline) of
        {ok, Slot} -> try Fun(Slot) after release(Slot) end;
        {error, timeout} = Error -> Error
    end.

%% @doc The calling process owns `Db' from now on. Returns once every job
%% of an earlier owner's activations, and of any drain in progress for
%% the database, is gone.
-spec adopt(binary()) -> ok.
adopt(Db) ->
    gen_server:call(?MODULE, {adopt, Db}, infinity).

%% @doc The current activation of a name, made if it has none. Only the
%% owner of the database may ask.
-spec activate(binary(), binary()) -> {ok, reference()} | {error, not_owner}.
activate(Db, Name) ->
    gen_server:call(?MODULE, {activate, Db, Name}, infinity).

%% @doc End the activation of a name, or of every name of the caller's
%% database (`all'): nothing tagged with it is admitted any more, and
%% this returns once its bound jobs are gone.
-spec deactivate(binary(), binary() | all) -> ok.
deactivate(Db, Name) ->
    gen_server:call(?MODULE, {deactivate, Db, Name}, infinity).

-spec info() -> map().
info() ->
    gen_server:call(?MODULE, info).

%% @doc Start the high-water marks again from the current values.
-spec reset_peaks() -> ok.
reset_peaks() ->
    gen_server:call(?MODULE, reset_peaks).

%%====================================================================
%% gen_server
%%====================================================================

%% Jobs bound to a previous manager are killed, and waited for, before
%% this one serves anything: admission resumes only once they are gone.
init([]) ->
    process_flag(trap_exit, true),
    ok = case ets:info(?JOBS) of
        undefined -> new_jobs_table();
        _ -> ok
    end,
    Old = [J || {J, _, _} <- ets:tab2list(?JOBS)],
    Mons = [erlang:monitor(process, J) || J <- Old],
    [exit(J, kill) || J <- Old],
    [receive {'DOWN', M, process, _, _} -> ok end || M <- Mons],
    true = ets:delete_all_objects(?JOBS),
    NodeMax = case application:get_env(barrel_design, node_jobs, 0) of
        N when is_integer(N), N > 0 -> N;
        _ -> max(1, erlang:system_info(schedulers_online) div 2)
    end,
    DbMax = case application:get_env(barrel_design, db_jobs, 2) of
        D when is_integer(D), D > 0 -> D;
        _ -> 2
    end,
    {ok, #{node_max => NodeMax, db_max => DbMax, slots => #{}, mons => #{}, used => 0,
           dbs => #{}, peak_used => 0, peak_running => 0, owners => #{}, active => #{},
           drains => #{}, adopters => #{}}}.

%% slots: Slot => #{db, tag, caller, cmon, job, jmon, release => [From], caller_down}
%% mons: MonitorRef => {caller | job, Slot} | {owner, Db}
%% owners: Db => {Pid, Mon}; active: {Db, Name} => {Activation, Owner}
%% drains: Ref => #{db, jobs => [JobMon], from => From | none}
handle_call({acquire, Db, Tag, Pid}, _From,
            #{node_max := NodeMax, db_max := DbMax, used := Used, dbs := Dbs} = S) ->
    case admitted(Db, Tag, S) of
        false ->
            {reply, {error, revoked}, S};
        true ->
            InDb = maps:get(Db, Dbs, 0),
            case Used < NodeMax andalso InDb < DbMax of
                true ->
                    Slot = make_ref(),
                    CMon = erlang:monitor(process, Pid),
                    #{slots := Slots, mons := Mons, peak_used := Peak} = S,
                    {reply, {ok, {Slot, self()}},
                     S#{slots := Slots#{Slot => #{db => Db, tag => Tag, caller => Pid,
                                                 cmon => CMon, job => none, release => [],
                                                 caller_down => false}},
                        mons := Mons#{CMon => {caller, Slot}}, used := Used + 1,
                        dbs := Dbs#{Db => InDb + 1}, peak_used := max(Peak, Used + 1)}};
                false ->
                    {reply, busy, S}
            end
    end;
handle_call({bind, Slot, Job}, _From, #{slots := Slots} = S) ->
    case maps:find(Slot, Slots) of
        {ok, #{db := Db, tag := Tag, job := none, caller_down := false} = E} ->
            case admitted(Db, Tag, S) of
                true -> {reply, ok, peak_running(bind_job(Slot, E, Job, S))};
                false -> exit(Job, kill), {reply, {error, revoked}, S}
            end;
        {ok, #{db := Db, tag := Tag, job := Old, jmon := OldMon, caller_down := false} = E} ->
            %% the runner replaced a job whose exit is not handled yet
            case is_process_alive(Old) of
                false ->
                    erlang:demonitor(OldMon, [flush]),
                    true = ets:delete(?JOBS, Old),
                    S1 = forget_job(OldMon, S#{mons := maps:remove(OldMon, maps:get(mons, S))}),
                    E1 = maps:remove(jmon, E#{job := none}),
                    case admitted(Db, Tag, S1) of
                        true -> {reply, ok, peak_running(bind_job(Slot, E1, Job, S1))};
                        false ->
                            exit(Job, kill),
                            {reply, {error, revoked},
                             S1#{slots := (maps:get(slots, S1))#{Slot := E1}}}
                    end;
                true ->
                    exit(Job, kill),
                    {reply, {error, revoked}, S}
            end;
        _ ->
            %% the caller is gone or the slot is unknown (granted by a
            %% manager that is gone): this job never runs
            exit(Job, kill),
            {reply, {error, revoked}, S}
    end;
handle_call({release, Slot}, From, #{slots := Slots} = S) ->
    case maps:find(Slot, Slots) of
        {ok, #{job := none}} ->
            {reply, ok, free(Slot, S)};
        {ok, #{release := Waiting} = E} ->
            {noreply, S#{slots := Slots#{Slot := E#{release := [From | Waiting]}}}};
        error ->
            {reply, ok, S}
    end;
handle_call({adopt, Db}, {Pid, _} = From, #{owners := Owners, mons := Mons} = S) ->
    S1 = case maps:find(Db, Owners) of
        {ok, {Pid, _}} ->
            S;
        {ok, {Old, OldMon}} ->
            erlang:demonitor(OldMon, [flush]),
            drain_owner(Db, Old, S#{owners := maps:remove(Db, Owners),
                                    mons := maps:remove(OldMon, Mons)});
        error ->
            S
    end,
    #{owners := Owners1, mons := Mons1} = S1,
    S2 = case maps:find(Db, Owners1) of
        {ok, {Pid, _}} -> S1;
        _ ->
            Mon = erlang:monitor(process, Pid),
            S1#{owners := Owners1#{Db => {Pid, Mon}}, mons := Mons1#{Mon => {owner, Db}}}
    end,
    case draining(Db, S2) of
        false -> {reply, ok, S2};
        true ->
            #{adopters := Adopters} = S2,
            {noreply, S2#{adopters := maps:update_with(Db, fun(L) -> [From | L] end, [From],
                                                       Adopters)}}
    end;
handle_call({activate, Db, Name}, {Pid, _}, #{owners := Owners, active := Active} = S) ->
    case maps:find(Db, Owners) of
        {ok, {Pid, _}} ->
            case maps:find({Db, Name}, Active) of
                {ok, {A, Pid}} ->
                    {reply, {ok, A}, S};
                _ ->
                    A = make_ref(),
                    {reply, {ok, A}, S#{active := Active#{{Db, Name} => {A, Pid}}}}
            end;
        _ ->
            {reply, {error, not_owner}, S}
    end;
handle_call({deactivate, Db, all}, {Pid, _} = From, #{active := Active} = S) ->
    Mine = [{K, A} || {{D, _} = K, {A, O}} <- maps:to_list(Active), D =:= Db, O =:= Pid],
    S1 = S#{active := maps:without([K || {K, _} <- Mine], Active)},
    drain(Db, [A || {_, A} <- Mine], From, S1);
handle_call({deactivate, Db, Name}, From, #{active := Active} = S) ->
    case maps:take({Db, Name}, Active) of
        {{A, _Owner}, Active1} -> drain(Db, [A], From, S#{active := Active1});
        error -> {reply, ok, S}
    end;
handle_call(info, _From, #{used := Used, node_max := NodeMax, db_max := DbMax, dbs := Dbs,
                           slots := Slots, peak_used := PU, peak_running := PR} = S) ->
    Jobs = [{Db, J} || #{db := Db, job := J} <- maps:values(Slots), J =/= none],
    {reply, #{node => Used, node_max => NodeMax, db_max => DbMax, dbs => Dbs,
              running => length(Jobs), jobs => Jobs, peak_used => PU, peak_running => PR,
              drains => map_size(maps:get(drains, S))}, S};
handle_call(reset_peaks, _From, #{used := Used} = S) ->
    {reply, ok, S#{peak_used := Used, peak_running := running(S)}}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({'DOWN', Mon, process, Pid, _}, #{mons := Mons, slots := Slots} = S) ->
    case maps:take(Mon, Mons) of
        {{caller, Slot}, Mons1} ->
            S1 = S#{mons := Mons1},
            case maps:find(Slot, Slots) of
                {ok, #{job := none}} ->
                    {noreply, free(Slot, S1)};
                {ok, #{job := Job} = E} ->
                    %% the guest must not outlive its caller: freed on its DOWN
                    exit(Job, kill),
                    {noreply, S1#{slots := Slots#{Slot := E#{caller_down := true}}}};
                error ->
                    {noreply, S1}
            end;
        {{job, Slot}, Mons1} ->
            true = ets:delete(?JOBS, Pid),
            S1 = forget_job(Mon, S#{mons := Mons1}),
            case maps:find(Slot, Slots) of
                {ok, #{caller_down := true}} ->
                    {noreply, free(Slot, S1)};
                {ok, #{release := [_ | _] = Waiting}} ->
                    [gen_server:reply(W, ok) || W <- Waiting],
                    {noreply, free(Slot, S1)};
                {ok, E} ->
                    %% the runner may start another job under the slot
                    {noreply, S1#{slots := Slots#{Slot := (maps:remove(jmon, E))#{job := none}}}};
                error ->
                    {noreply, S1}
            end;
        {{owner, Db}, Mons1} ->
            #{owners := Owners} = S,
            S1 = case maps:find(Db, Owners) of
                {ok, {Pid, Mon}} -> S#{owners := maps:remove(Db, Owners)};
                _ -> S
            end,
            {noreply, drain_owner(Db, Pid, S1#{mons := Mons1})};
        error ->
            {noreply, S}
    end;
handle_info({'EXIT', _Job, _Reason}, S) ->
    %% a linked job ended; its 'DOWN' does the accounting
    {noreply, S};
handle_info(_Info, S) ->
    {noreply, S}.

%%====================================================================
%% Activations and drains
%%====================================================================

admitted(_Db, none, _S) ->
    true;
admitted(Db, {Name, A}, #{active := Active, owners := Owners}) ->
    case {maps:find({Db, Name}, Active), maps:find(Db, Owners)} of
        {{ok, {A, Owner}}, {ok, {Owner, _}}} -> is_process_alive(Owner);
        _ -> false
    end;
admitted(_Db, _Tag, _S) ->
    false.

%% Every activation an owner holds for a database ends.
drain_owner(Db, Owner, #{active := Active} = S) ->
    Gone = [{K, A} || {{D, _} = K, {A, O}} <- maps:to_list(Active), D =:= Db, O =:= Owner],
    S1 = S#{active := maps:without([K || {K, _} <- Gone], Active)},
    case drain(Db, [A || {_, A} <- Gone], none, S1) of
        {reply, ok, S2} -> S2;
        {noreply, S2} -> S2
    end.

%% Kill the bound jobs of some activations; the answer, to From, comes
%% once they are gone. The drain record names the database, so an
%% adopter waits for it even after the activations are removed.
drain(Db, Activations, From, #{slots := Slots, drains := Drains} = S) ->
    Jobs = [{J, JMon} || #{db := D, tag := {_, A}, job := J, jmon := JMon} <- maps:values(Slots),
                         D =:= Db, J =/= none, lists:member(A, Activations)],
    [exit(J, {shutdown, revoked}) || {J, _} <- Jobs],
    case Jobs of
        [] ->
            {reply, ok, S};
        _ ->
            Ref = make_ref(),
            Rec = #{db => Db, jobs => [M || {_, M} <- Jobs], from => From},
            Reply = case From of none -> noreply; _ -> noreply end,
            {Reply, S#{drains := Drains#{Ref => Rec}}}
    end.

%% A job monitor went away: drains waiting on it may be done.
forget_job(JMon, #{drains := Drains} = S) ->
    {Done, Left} = maps:fold(fun(Ref, #{jobs := Jobs} = Rec, {D, L}) ->
        case lists:delete(JMon, Jobs) of
            [] -> {[Rec | D], L};
            Jobs1 -> {D, L#{Ref => Rec#{jobs := Jobs1}}}
        end
    end, {[], #{}}, Drains),
    [gen_server:reply(From, ok) || #{from := From} <- Done, From =/= none],
    S1 = S#{drains := Left},
    lists:foldl(fun(#{db := Db}, Acc) -> answer_adopters(Db, Acc) end, S1, Done).

draining(Db, #{drains := Drains}) ->
    lists:any(fun(#{db := D}) -> D =:= Db end, maps:values(Drains)).

answer_adopters(Db, #{adopters := Adopters} = S) ->
    case draining(Db, S) of
        true -> S;
        false ->
            [gen_server:reply(From, ok) || From <- maps:get(Db, Adopters, [])],
            S#{adopters := maps:remove(Db, Adopters)}
    end.

%%====================================================================
%% Slots
%%====================================================================

%% The job is linked, so it dies with this process, and listed, so a
%% restarted manager can make sure it is gone.
bind_job(Slot, #{db := Db, tag := Tag} = E, Job, #{slots := Slots, mons := Mons} = S) ->
    JMon = erlang:monitor(process, Job),
    true = link(Job),
    true = ets:insert(?JOBS, {Job, Db, Tag}),
    S#{slots := Slots#{Slot := E#{job := Job, jmon => JMon}}, mons := Mons#{JMon => {job, Slot}}}.

free(Slot, #{slots := Slots, mons := Mons, used := Used, dbs := Dbs} = S) ->
    case maps:take(Slot, Slots) of
        {#{db := Db} = E, Rest} ->
            _ = case E of
                #{job := J} when is_pid(J) -> ets:delete(?JOBS, J);
                _ -> true
            end,
            {Mons1, S0} = lists:foldl(fun(K, {Acc, SAcc}) ->
                case maps:find(K, E) of
                    {ok, M} ->
                        erlang:demonitor(M, [flush]),
                        SAcc1 = case K of jmon -> forget_job(M, SAcc); _ -> SAcc end,
                        {maps:remove(M, Acc), SAcc1};
                    error -> {Acc, SAcc}
                end
            end, {Mons, S}, [cmon, jmon]),
            Dbs1 = case maps:get(Db, Dbs, 0) of
                N when N > 1 -> Dbs#{Db => N - 1};
                _ -> maps:remove(Db, Dbs)
            end,
            S0#{slots := Rest, mons := Mons1, used := Used - 1, dbs := Dbs1};
        error ->
            S
    end.

running(#{slots := Slots}) ->
    length([J || #{job := J} <- maps:values(Slots), J =/= none]).

peak_running(#{peak_running := P} = S) ->
    S#{peak_running := max(P, running(S))}.
