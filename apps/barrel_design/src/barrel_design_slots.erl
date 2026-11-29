%% @doc Concurrency caps for guest jobs, per node and per database.
%%
%% Every guest call runs under a slot: indexing batches, previews and
%% read-time reducers. A slot is held by its caller and bound to the job
%% process the runner spawns, and it lives as long as either: when the
%% caller dies its job is killed, and the slot is freed only once that
%% job is gone, so a cancelled request never frees capacity while its
%% guest still runs. `acquire/1' answers `busy' at once; `acquire/2'
%% waits until a deadline.
%%
%% `node_jobs' defaults to half the schedulers (at least 1), `db_jobs'
%% to 2. info/0 reports held slots, running jobs and their high-water
%% marks.
-module(barrel_design_slots).
-behaviour(gen_server).

-export([start_link/0, acquire/1, acquire/2, acquire/3, bind/2, release/1, with/3, info/0,
         reset_peaks/0, kill/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-opaque slot() :: reference().
-export_type([slot/0]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec acquire(binary()) -> {ok, slot()} | busy.
acquire(Db) ->
    gen_server:call(?MODULE, {acquire, Db, none, self()}, infinity).

%% @doc Wait for a slot until `Deadline' (monotonic milliseconds).
-spec acquire(binary(), integer() | infinity) -> {ok, slot()} | {error, timeout}.
acquire(Db, Deadline) ->
    acquire(Db, Deadline, none).

%% @doc acquire/2 for the jobs of one design, which kill/2 can stop.
-spec acquire(binary(), integer() | infinity, term()) -> {ok, slot()} | {error, timeout}.
acquire(Db, Deadline, Tag) ->
    wait_slot(Db, Deadline, Tag, 2).

wait_slot(Db, Deadline, Tag, Pause) ->
    case gen_server:call(?MODULE, {acquire, Db, Tag, self()}, infinity) of
        {ok, _} = Ok -> Ok;
        busy ->
            case left(Deadline) of
                L when L =< 0 -> {error, timeout};
                L -> timer:sleep(min(Pause, L)), wait_slot(Db, Deadline, Tag, min(Pause * 2, 50))
            end
    end.

%% @doc Kill the running jobs of a design: it was deactivated, and none
%% of its guest code may run after that.
-spec kill(binary(), term()) -> ok.
kill(Db, Tag) ->
    gen_server:call(?MODULE, {kill, Db, Tag}, infinity).

left(infinity) -> 50;
left(Deadline) -> Deadline - erlang:monotonic_time(millisecond).

%% @doc The job process now running under the slot.
-spec bind(slot(), pid()) -> ok.
bind(Slot, Job) ->
    gen_server:call(?MODULE, {bind, Slot, Job}, infinity).

%% @doc Give the slot back; returns once its job, if any, is gone.
-spec release(slot()) -> ok.
release(Slot) ->
    gen_server:call(?MODULE, {release, Slot}, infinity).

%% @doc Run `Fun(Slot)' under a slot taken before `Deadline'.
-spec with(binary(), integer() | infinity, fun((slot()) -> T)) -> T | {error, timeout}.
with(Db, Deadline, Fun) ->
    case acquire(Db, Deadline) of
        {ok, Slot} -> try Fun(Slot) after release(Slot) end;
        {error, timeout} = Error -> Error
    end.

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

init([]) ->
    NodeMax = case application:get_env(barrel_design, node_jobs, 0) of
        N when is_integer(N), N > 0 -> N;
        _ -> max(1, erlang:system_info(schedulers_online) div 2)
    end,
    DbMax = case application:get_env(barrel_design, db_jobs, 2) of
        D when is_integer(D), D > 0 -> D;
        _ -> 2
    end,
    {ok, #{node_max => NodeMax, db_max => DbMax, slots => #{}, mons => #{}, used => 0,
           dbs => #{}, peak_used => 0, peak_running => 0}}.

%% slots: Slot => #{db, caller, cmon, job, jmon, release => [From], caller_down}
%% mons: MonitorRef => {caller | job, Slot}
handle_call({kill, Db, Tag}, _From, #{slots := Slots} = S) ->
    [exit(J, kill) || #{db := D, tag := T, job := J} <- maps:values(Slots),
                      D =:= Db, T =:= Tag, J =/= none],
    {reply, ok, S};
handle_call({acquire, Db, Tag, Pid}, _From,
            #{node_max := NodeMax, db_max := DbMax, used := Used, dbs := Dbs} = S) ->
    InDb = maps:get(Db, Dbs, 0),
    case Used < NodeMax andalso InDb < DbMax of
        true ->
            Slot = make_ref(),
            CMon = erlang:monitor(process, Pid),
            #{slots := Slots, mons := Mons, peak_used := Peak} = S,
            {reply, {ok, Slot},
             S#{slots := Slots#{Slot => #{db => Db, tag => Tag, caller => Pid, cmon => CMon,
                                         job => none, release => [], caller_down => false}},
                mons := Mons#{CMon => {caller, Slot}}, used := Used + 1,
                dbs := Dbs#{Db => InDb + 1}, peak_used := max(Peak, Used + 1)}};
        false ->
            {reply, busy, S}
    end;
handle_call({bind, Slot, Job}, _From, #{slots := Slots} = S) ->
    case maps:find(Slot, Slots) of
        {ok, #{job := none, caller_down := false} = E} ->
            {reply, ok, peak_running(bind_job(Slot, E, Job, S))};
        {ok, #{job := Old, jmon := OldMon, caller_down := false} = E} ->
            %% the runner replaced a job whose exit is not handled yet
            case is_process_alive(Old) of
                false ->
                    erlang:demonitor(OldMon, [flush]),
                    S1 = S#{mons := maps:remove(OldMon, maps:get(mons, S))},
                    {reply, ok, peak_running(bind_job(Slot, E, Job, S1))};
                true ->
                    exit(Job, kill),
                    {reply, ok, S}
            end;
        _ ->
            %% the caller is gone, a job is already bound or the slot is
            %% unknown: this job never runs
            exit(Job, kill),
            {reply, ok, S}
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
handle_call(info, _From, #{used := Used, node_max := NodeMax, db_max := DbMax, dbs := Dbs,
                           slots := Slots, peak_used := PU, peak_running := PR} = S) ->
    Jobs = [{Db, J} || #{db := Db, job := J} <- maps:values(Slots), J =/= none],
    {reply, #{node => Used, node_max => NodeMax, db_max => DbMax, dbs => Dbs,
              running => length(Jobs), jobs => Jobs, peak_used => PU, peak_running => PR}, S};
handle_call(reset_peaks, _From, #{used := Used} = S) ->
    {reply, ok, S#{peak_used := Used, peak_running := running(S)}}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({'DOWN', Mon, process, _, _}, #{mons := Mons, slots := Slots} = S) ->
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
            S1 = S#{mons := Mons1},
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
        error ->
            {noreply, S}
    end;
handle_info(_Info, S) ->
    {noreply, S}.

bind_job(Slot, E, Job, #{slots := Slots, mons := Mons} = S) ->
    JMon = erlang:monitor(process, Job),
    S#{slots := Slots#{Slot := E#{job := Job, jmon => JMon}}, mons := Mons#{JMon => {job, Slot}}}.

free(Slot, #{slots := Slots, mons := Mons, used := Used, dbs := Dbs} = S) ->
    case maps:take(Slot, Slots) of
        {#{db := Db} = E, Rest} ->
            Mons1 = lists:foldl(fun(K, Acc) ->
                case maps:find(K, E) of
                    {ok, M} -> erlang:demonitor(M, [flush]), maps:remove(M, Acc);
                    error -> Acc
                end
            end, Mons, [cmon, jmon]),
            Dbs1 = case maps:get(Db, Dbs, 0) of
                N when N > 1 -> Dbs#{Db => N - 1};
                _ -> maps:remove(Db, Dbs)
            end,
            S#{slots := Rest, mons := Mons1, used := Used - 1, dbs := Dbs1};
        error ->
            S
    end.

running(#{slots := Slots}) ->
    length([J || #{job := J} <- maps:values(Slots), J =/= none]).

peak_running(#{peak_running := P} = S) ->
    S#{peak_running := max(P, running(S))}.
