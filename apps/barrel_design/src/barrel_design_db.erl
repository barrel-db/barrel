%% @doc One source database: its derived store, its installed designs
%% and one indexer per active view.
%%
%% docdb has no database lifecycle events, so this process polls until
%% the database is open, then binds to its instance id. The store lives
%% in a directory named after that instance: a database deleted and
%% recreated under the same name, restored or branched gets a new id and
%% therefore an empty store, and the old directory is removed. When the
%% database closes, the indexers stop and the process waits for it to
%% open again; they resume from their durable checkpoints.
-module(barrel_design_db).
-behaviour(gen_server).

-export([start_link/2, install/3, uninstall/2, view/2, list/1, call/2, validate/3,
         reconcile/1]).
-export([init/1, handle_continue/2, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2]).

-define(TABLE, barrel_design_dbs).

start_link(Db, Mode) ->
    gen_server:start_link(?MODULE, {Db, Mode}, []).

install(Pid, Design, Modules) -> call(Pid, {install, Design, Modules}).
uninstall(Pid, Name) -> call(Pid, {uninstall, Name}).
view(Pid, Key) -> call(Pid, {view, Key}).
list(Pid) -> call(Pid, list).

%% @doc Check a design and its modules as install would, storing nothing.
validate(Pid, Design, Modules) -> call(Pid, {validate, Design, Modules}).

%% @doc Apply the database's publication statements now; returns the
%% state of each name and statement.
reconcile(Pid) -> call(Pid, reconcile).


%% A process that stopped on its own (a database left without designs)
%% answers `worker_gone': the caller may start a new one.
call(Pid, Msg) ->
    try gen_server:call(Pid, Msg, 60000)
    catch
        exit:{Gone, {gen_server, call, _}} when Gone =:= noproc; Gone =:= normal ->
            {error, worker_gone};
        exit:{_, {gen_server, call, _}} ->
            {error, not_found}
    end.

%% The slot manager hands this process the database only once every
%% guest job of a previous owner's activations is gone.
init({Db, Mode}) ->
    process_flag(trap_exit, true),
    ok = barrel_design_slots:adopt(Db),
    erlang:send_after(1000, self(), sweep_cursors),
    {ok, #{db => Db, mode => Mode, phase => waiting, views => #{}, designs => #{},
           activations => #{},
           store => undefined, instance => undefined, db_mon => undefined,
           backoff => 50, report => #{}, doc_seq => first, att_seq => first,
           reconciled_at => 0, restarts => #{}, open_timer => undefined,
           waiting_since => now_ms(), idle_since => undefined}, {continue, open}}.

handle_continue(open, S) ->
    open(S).

%% Poll until the database is open, then bind to it. A process left
%% waiting longer than `detach_ms' stops; discovery starts a new one
%% once the database is open with designs.
open(#{db := Db, waiting_since := Since} = S) ->
    case {barrel_docdb:db_pid(Db), barrel_docdb:db_instance_id(Db)} of
        {{ok, Pid}, {ok, Inst}} -> bind(Pid, Inst, S);
        _ ->
            case now_ms() - Since >= detach_ms() of
                true -> {stop, normal, S};
                false -> {noreply, retry_open(S)}
            end
    end.

%% The one reconnect timer: a new one replaces the pending one, and a
%% message from a replaced timer is ignored.
schedule_open(Delay, #{open_timer := Timer} = S) ->
    _ = case Timer of
        {_, TRef} -> erlang:cancel_timer(TRef);
        undefined -> ok
    end,
    Tag = make_ref(),
    S#{open_timer := {Tag, erlang:send_after(Delay, self(), {open, Tag})}}.

retry_open(#{backoff := Backoff} = S) ->
    schedule_open(Backoff, S#{backoff := min(Backoff * 2, 1000)}).

detach_ms() -> app_env(detach_ms, 30000).

bind(Pid, Inst, #{db := Db, mode := Mode} = S) ->
    case barrel_design_catalog:designs(Db) of
        {ok, Designs} when map_size(Designs) =:= 0, Mode =/= install ->
            case barrel_design_catalog:has_statements(Db) of
                true ->
                    %% publication records to follow
                    bind_store(Pid, Inst, Designs, S);
                false ->
                    %% nothing installed (or a fresh database under this name)
                    ok = barrel_design_store:clean_db_dir(Db, none),
                    {stop, normal, S}
            end;
        {ok, Designs} ->
            bind_store(Pid, Inst, Designs, S);
        {error, _} ->
            {noreply, schedule_open(50, S)}
    end.

bind_store(Pid, Inst, Designs, S) ->
    %% no file under the root is touched unless the running registry
    %% holds the root for barrel_design
    case barrel_design_reservation:held() of
        true ->
            bind_reserved(Pid, Inst, Designs, S);
        false ->
            logger:notice("barrel_design: ~s waits for its data_dir reservation", [maps:get(db, S)]),
            {noreply, retry_open(S)}
    end.

bind_reserved(Pid, Inst, Designs, #{db := Db} = S) ->
    ok = barrel_design_store:clean_db_dir(Db, Inst),
    ok = barrel_design_store:mark(Db, Inst),
    {ok, Env} = barrel_docdb:store_env(Db),
    case barrel_design_store:open(barrel_design_store:instance_dir(Db, Inst), Env) of
        {ok, Store} ->
            S1 = S#{phase := open, store := Store, instance := Inst, designs := Designs,
                    db_mon := erlang:monitor(process, Pid), backoff := 50,
                    mode := restore, restarts := #{}, idle_since := undefined},
            S2 = maps:fold(fun(_Name, Design, Acc) -> start_design(Design, Acc) end,
                           S1, Designs),
            %% a decision written before a crash is finished from what the
            %% store holds, not from memory
            ok = sweep_orphans(S2),
            S3 = do_reconcile(S2),
            publish(S3),
            erlang:send_after(poll_ms(), self(), statement_poll),
            {noreply, S3};
        {error, Reason} ->
            %% the store may still be closing after a restart
            logger:notice("barrel_design: ~s store not open yet: ~p", [Db, Reason]),
            {noreply, retry_open(S)}
    end.

%% A call while waiting binds at once when the database is open again,
%% so an install right after a database is recreated does not fail.
handle_call(Msg, From, #{phase := waiting} = S) ->
    S0 = case Msg of
        {install, _, _} -> S#{mode := install};
        _ -> S
    end,
    case open(S0) of
        {noreply, #{phase := open} = S1} -> handle_call(Msg, From, S1);
        {noreply, S1} -> {reply, {error, db_not_open}, S1};
        {stop, Reason, S1} -> {stop, Reason, {error, db_not_open}, S1}
    end;
%% A snapshot is kept only for a read started under the design's current
%% activation: a late pin after a withdrawal (and a reinstall of the same
%% name) is refused.
handle_call({pin, Inst, Vid, Gen, Snap, Mods, Act}, _From,
            #{db := Db, instance := Inst, designs := Designs, activations := Acts} = S) ->
    Current = [N || {N, #{views := Vs}} <- maps:to_list(Designs), V <- maps:keys(Vs),
                    barrel_design_index:view_id(N, V) =:= Vid, maps:get(N, Acts, none) =:= Act],
    case Current of
        [_ | _] ->
            ok = barrel_design_cursor:evict(Db, app_env(max_cursors, 256)),
            {reply, {ok, barrel_design_cursor:insert(Db, Inst, Vid, Gen, Snap, Mods, Act, self())},
             S};
        [] ->
            {reply, {error, revoked}, S}
    end;
handle_call({pin, _, _, _, _, _, _}, _From, S) ->
    {reply, {error, unavailable}, S};
handle_call({install, Design, Modules}, _From, S) ->
    case local_allowed(Design, S) of
        true ->
            case do_install(Design, Modules, S) of
                {ok, Reply, S1} -> publish(S1), {reply, {ok, Reply}, S1};
                {error, _} = Error -> {reply, Error, S}
            end;
        Name ->
            {reply, {error, {published_design, Name}}, S}
    end;
handle_call({uninstall, Name}, _From, #{db := Db, designs := Designs} = S) ->
    case {published_active(Db, Name), maps:take(Name, Designs)} of
        {true, _} ->
            {reply, {error, {published_design, Name}}, S};
        {false, {Design, Rest}} ->
            %% the record first: a crash after it is finished at bind;
            %% then no guest of the design runs any more
            ok = barrel_design_catalog:delete_design(Db, Name),
            S0 = end_activation(Name, S),
            S1 = stop_design(Design, S0#{designs := Rest}),
            ok = gc_modules(S1),
            publish(S1),
            {reply, ok, S1};
        {false, error} ->
            {reply, {error, not_found}, S}
    end;
handle_call({validate, Design0, Modules}, _From, #{db := Db} = S) ->
    case barrel_design_manifest:normalize(Design0) of
        {ok, Design} ->
            case check_modules(Design, Modules, Db) of
                ok -> {reply, {ok, Design}, S};
                {error, _} = Error -> {reply, Error, S}
            end;
        {error, _} = Error ->
            {reply, Error, S}
    end;
handle_call(reconcile, _From, S) ->
    S1 = do_reconcile(S),
    publish(S1),
    {reply, {ok, maps:get(report, S1)}, S1};
handle_call({view, Key}, _From, #{views := Views, store := Store, instance := Inst} = S) ->
    case maps:find(Key, Views) of
        {ok, #{pid := Pid, vid := Vid}} ->
            {reply, {ok, #{pid => Pid, vid => Vid, store => Store, instance => Inst}}, S};
        error -> {reply, {error, not_found}, S}
    end;
handle_call(list, _From, #{designs := Designs} = S) ->
    {reply, {ok, Designs}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(statement_poll, #{phase := open} = S) ->
    erlang:send_after(poll_ms(), self(), statement_poll),
    S2 = case statements_moved(S) of
        {true, S1} ->
            S1a = do_reconcile(S1),
            publish(S1a),
            S1a;
        {false, S1} ->
            S1
    end,
    idle_check(S2);
handle_info(statement_poll, S) ->
    {noreply, S};
handle_info(sweep_cursors, #{db := Db} = S) ->
    Ttl = app_env(cursor_ttl_ms, 30000),
    ok = barrel_design_cursor:expire(Db, Ttl),
    erlang:send_after(max(1000, Ttl div 4), self(), sweep_cursors),
    {noreply, S};
handle_info({open, Tag}, #{phase := waiting, open_timer := {Tag, _}} = S) ->
    open(S#{open_timer := undefined});
handle_info({open, _}, S) ->
    {noreply, S};
handle_info({'DOWN', Mon, process, _, _}, #{db_mon := Mon} = S) ->
    {noreply, unbind(S)};
handle_info({'EXIT', Pid, Reason}, #{views := Views} = S) ->
    case [K || {K, #{pid := P}} <- maps:to_list(Views), P =:= Pid] of
        [Key] ->
            case Reason of
                {shutdown, {instance_changed, _}} -> {noreply, unbind(S)};
                {shutdown, {db_unavailable, _}} -> {noreply, unbind(S)};
                _ ->
                    %% restart it later; it resumes from its checkpoint.
                    %% Readers stop seeing it now, and only this restart
                    %% (not an older one) may start it again.
                    logger:warning("barrel_design: indexer ~p exited: ~p", [Key, Reason]),
                    Ref = make_ref(),
                    erlang:send_after(app_env(view_restart_ms, 1000), self(), {restart, Key, Ref}),
                    #{restarts := Restarts} = S,
                    S1 = S#{views := maps:remove(Key, Views), restarts := Restarts#{Key => Ref}},
                    publish(S1),
                    {noreply, S1}
            end;
        [] ->
            {noreply, S}
    end;
handle_info({restart, {Name, VName} = Key, Ref},
            #{phase := open, designs := Designs, restarts := Restarts} = S) ->
    case maps:find(Key, Restarts) of
        {ok, Ref} ->
            S0 = S#{restarts := maps:remove(Key, Restarts)},
            case Designs of
                #{Name := #{views := #{VName := Def}, version := Ver}} ->
                    S1 = start_view(Name, VName, Def, Ver, S0),
                    publish(S1),
                    {noreply, S1};
                _ ->
                    {noreply, S0}
            end;
        _ ->
            %% scheduled before a rebind, a replacement or a removal
            {noreply, S}
    end;
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    _ = unbind(S),
    ok.

%% The database went away (or was replaced): stop indexing and wait.
unbind(#{phase := waiting} = S) -> S;
unbind(#{db := Db, views := Views, store := Store, db_mon := Mon} = S) ->
    [stop_pid(P) || #{pid := P} <- maps:values(Views)],
    %% the store closes only once every guest job of this instance's
    %% activations is gone
    ok = drain_db(Db),
    ok = barrel_design_cursor:release_db(Db),
    _ = Mon =/= undefined andalso erlang:demonitor(Mon, [flush]),
    _ = Store =/= undefined andalso barrel_design_store:close(Store),
    ets:delete(?TABLE, Db),
    schedule_open(50, S#{phase := waiting, views := #{}, store := undefined,
                         instance := undefined, db_mon := undefined, restarts := #{},
                         waiting_since := now_ms(), activations := #{}}).

%% Ask the slot manager to end this database's activations and wait for
%% their jobs, with no deadline. If it is down, its jobs die with it
%% (they are linked): wait for each one listed in the jobs table.
drain_db(Db) ->
    case whereis(barrel_design_slots) of
        undefined ->
            await_jobs(Db);
        Manager ->
            Req = gen_server:send_request(Manager, {deactivate, Db, all}),
            case gen_server:receive_response(Req, infinity) of
                {reply, ok} -> ok;
                {error, _} -> await_jobs(Db)
            end
    end.

await_jobs(Db) ->
    Jobs = try ets:select(barrel_design_slots:jobs_table(), [{{'$1', Db, '_'}, [], ['$1']}])
           catch error:badarg -> []
           end,
    Mons = [erlang:monitor(process, J) || J <- Jobs],
    [receive {'DOWN', M, process, _, _} -> ok end || M <- Mons],
    ok.

%% No guest of the name runs once this returns; its cursors go.
end_activation(Name, #{db := Db, views := Views, activations := Acts} = S) ->
    ok = barrel_design_slots:deactivate(Db, Name),
    Vids = [Vid || {{N, _}, #{vid := Vid}} <- maps:to_list(Views), N =:= Name],
    ok = barrel_design_cursor:release_views(Db, Vids),
    S#{activations := maps:remove(Name, Acts)}.

%% Returns once the process is gone, killed if it does not stop in 5 s.
stop_pid(Pid) ->
    unlink(Pid),
    Ref = erlang:monitor(process, Pid),
    exit(Pid, shutdown),
    receive {'DOWN', Ref, process, Pid, _} -> ok
    after 5000 ->
        exit(Pid, kill),
        receive {'DOWN', Ref, process, Pid, _} -> ok end
    end.

%% An open process with nothing to follow (no design, no statement)
%% stops after `detach_ms'; discovery starts a new one if needed.
idle_check(#{designs := Designs, report := Report} = S)
        when map_size(Designs) =:= 0, map_size(Report) =:= 0 ->
    Now = now_ms(),
    case maps:get(idle_since, S) of
        undefined -> {noreply, S#{idle_since := Now}};
        Since ->
            case Now - Since >= detach_ms() of
                true -> {stop, normal, S};
                false -> {noreply, S}
            end
    end;
idle_check(S) ->
    {noreply, S#{idle_since := undefined}}.

%%====================================================================
%% Publication
%%====================================================================

poll_ms() -> app_env(statement_poll_ms, 1000).

%% A local install or uninstall never replaces an active publication.
local_allowed(Design, #{db := Db}) ->
    case Design of
        #{name := Name} when is_binary(Name) ->
            case published_active(Db, Name) of
                true -> Name;
                false -> true
            end;
        #{<<"name">> := Name} when is_binary(Name) ->
            case published_active(Db, Name) of
                true -> Name;
                false -> true
            end;
        _ -> true
    end.

published_active(Db, Name) ->
    case barrel_design_catalog:record(Db, Name) of
        {ok, #{origin := published, status := active}} -> true;
        _ -> false
    end.

%% Whether a statement or one of its attachments changed since the last
%% look, or a statement waits for modules and the periodic retry is due.
statements_moved(#{db := Db, doc_seq := DocSeq, att_seq := AttSeq, report := Report,
                   reconciled_at := At} = S) ->
    {DocMoved, DocSeq1} = feed_moved(fun(Since) ->
        barrel_docdb:get_changes(Db, Since, #{limit => 1000})
    end, DocSeq, fun(#{id := Id}) -> statement_id(Id); (_) -> false end),
    {AttMoved, AttSeq1} = feed_moved(fun(Since) ->
        barrel_docdb:att_changes(Db, Since, #{limit => 1000})
    end, AttSeq, fun(#{doc_id := Id}) -> statement_id(Id); (_) -> false end),
    Waiting = lists:any(fun(#{statements := Sts}) ->
                                lists:any(fun(#{state := St}) -> St =:= waiting_for_modules end, Sts)
                        end, maps:values(Report)),
    Due = Waiting andalso now_ms() - At >= app_env(reconcile_ms, 5000),
    {DocMoved orelse AttMoved orelse Due, S#{doc_seq := DocSeq1, att_seq := AttSeq1}}.

feed_moved(Read, Since, Relevant) ->
    try Read(Since) of
        {ok, [], Last} -> {false, Last};
        {ok, Changes, Last} ->
            case lists:any(Relevant, Changes) of
                true -> {true, Last};
                false -> feed_moved(Read, Last, Relevant)
            end;
        _ ->
            %% a store without attachment sync: the periodic retry covers it
            {false, Since}
    catch
        _:_ -> {false, Since}
    end.

statement_id(<<"barrel_design:", _/binary>>) -> true;
statement_id(_) -> false.

%% Every name with statements or a published record, decided from its
%% mark and its trusted statements. The record is the commit point;
%% starting, upgrading or stopping views follows it, and running this
%% again changes nothing.
%% A database that closed under it is left as it is: its process sees the
%% close next and unbinds, and the next bind reconciles again.
do_reconcile(#{db := Db, instance := Inst} = S) ->
    Policy = barrel_design_publish:policy(),
    try
        case {barrel_design_publish:statements(Db, Policy), barrel_design_catalog:records(Db)} of
            {{ok, Entries}, {ok, Records}} -> do_reconcile(Entries, Records, Policy, S);
            _ -> S
        end
    catch
        %% a call to the database process that ended because the database
        %% closed between two of the reads
        exit:Exit:Stack ->
            case {Exit, barrel_docdb:db_instance_id(Db)} of
                {{_, {gen_server, call, _}}, {ok, Inst}} -> erlang:raise(exit, Exit, Stack);
                {{_, {gen_server, call, _}}, _} -> S;
                _ -> erlang:raise(exit, Exit, Stack)
            end
    end.

do_reconcile(Entries, Records, Policy, S) ->
    ByName = lists:foldl(fun(#{statement := #{name := N}} = E, Acc) ->
                                 maps:update_with(N, fun(L) -> [E | L] end, [E], Acc);
                            (E, Acc) ->
                                 maps:update_with(undefined, fun(L) -> [E | L] end, [E], Acc)
                         end, #{}, Entries),
    Names = lists:usort([N || N <- maps:keys(ByName), N =/= undefined]
                        ++ [N || {N, #{origin := published}} <- maps:to_list(Records)]),
    {S1, Report} = lists:foldl(fun(Name, {Acc, Rep}) ->
        Record = maps:get(Name, Records, #{design => none, origin => published, mark => none,
                                           provenance => none, status => none}),
        {Acc1, Entry} = reconcile_name(Name, maps:get(Name, ByName, []), Record, Policy, Acc),
        {Acc1, Rep#{Name => Entry}}
    end, {S, #{}}, Names),
    Others = [#{id => Id, state => St} || #{id := Id, state := St} <- maps:get(undefined, ByName, [])],
    Report1 = case Others of
        [] -> Report;
        _ -> Report#{undefined => #{state => malformed, statements => Others}}
    end,
    S1#{report := Report1, reconciled_at := now_ms()}.

reconcile_name(_Name, Entries, #{origin := local, design := D} = Record, _Policy, S)
  when D =/= none ->
    {S, report(Record, local_install, [E#{state := local_install} || E <- Entries])};
reconcile_name(Name, Entries, Record, Policy, #{db := Db} = S) ->
    Trusted = [E || #{state := trusted} = E <- Entries],
    ProvTrusted = case Record of
        #{provenance := #{} = P} -> barrel_design_publish:trusted_now(Db, P, Policy);
        _ -> false
    end,
    case barrel_design_publish:decide(Record, Trusted, ProvTrusted) of
        keep ->
            {S, report(Record, name_state(Record), states(Record, Entries))};
        refuse ->
            R1 = Record#{design := none, status := refused_by_policy},
            S1 = deactivate(Name, R1, S),
            {S1, report(R1, refused_by_policy, states(R1, Entries))};
        {conflict, N} ->
            R1 = Record#{design := none, mark := #{version => N, action => conflict, manifest => null},
                         provenance := none, status := version_conflict},
            S1 = deactivate(Name, R1, S),
            {S1, report(R1, version_conflict, states(R1, Entries))};
        {withdraw, E} ->
            #{statement := #{version := V}} = E,
            R1 = Record#{design := none, origin := published,
                         mark := #{version => V, action => withdraw, manifest => null},
                         provenance := provenance(E), status := withdrawn},
            S1 = deactivate(Name, R1, S),
            {S1, report(R1, withdrawn, states(R1, Entries))};
        {activate, E} ->
            activate(Name, E, Record, Entries, S)
    end.

activate(Name, #{design := Design, statement := #{version := V, manifest := D}} = E, Record,
         Entries, #{db := Db, designs := Designs} = S) ->
    case barrel_design_publish:module_bytes(Db, E) of
        {ok, Bytes} ->
            case check_modules(Design, Bytes, Db) of
                ok ->
                    ok = store_modules(Design, Bytes, Db),
                    R1 = Record#{design := Design, origin := published,
                                 mark := #{version => V, action => publish, manifest => D},
                                 provenance := provenance(E), status := active},
                    ok = barrel_design_catalog:put_record(Db, Name, R1),
                    S1 = case maps:find(Name, Designs) of
                        {ok, Previous} -> upgrade(Previous, Design, S);
                        error -> start_design(Design, S)
                    end,
                    S2 = S1#{designs := (maps:get(designs, S1))#{Name => Design}},
                    ok = gc_modules(S2),
                    {S2, report(R1, active, states(R1, Entries))};
                {error, Why} ->
                    {S, report(Record, name_state(Record),
                               mark_entry(states(Record, Entries), E, {rejected, Why}))}
            end;
        Missing ->
            State = case name_state(Record) of
                none -> Missing;
                Other -> Other
            end,
            {S, report(Record, State, mark_entry(states(Record, Entries), E, Missing))}
    end.

%% No guest code of a deactivated design runs once its record is
%% written: its activation ends (bound jobs killed and gone, nothing new
%% admitted), its cursors go, its views stop.
deactivate(Name, Record, #{db := Db, designs := Designs} = S) ->
    ok = barrel_design_catalog:put_record(Db, Name, Record),
    S0 = end_activation(Name, S),
    S1 = case maps:take(Name, Designs) of
        {Design, Rest} -> stop_design(Design, S0#{designs := Rest});
        error -> S0
    end,
    ok = gc_modules(S1),
    S1.

provenance(#{id := Id, payload_digest := P, statement := #{key_id := K, db := Src, name := N}}) ->
    #{statement_id => Id, payload_digest => P, key_id => K, source_db => Src, name => N}.

name_state(#{status := active, origin := published}) -> active;
name_state(#{status := S}) when S =:= withdrawn; S =:= version_conflict;
                                S =:= refused_by_policy -> S;
name_state(_) -> none.

%% Each statement's state against the record: the accepted one, those
%% ranked below, those of a conflicting version.
states(#{mark := Mark, provenance := Prov}, Entries) ->
    [E#{state := entry_state(E, Mark, Prov)} || E <- Entries].

entry_state(#{state := trusted, id := Id}, _Mark, #{statement_id := Id}) -> accepted;
entry_state(#{state := trusted, statement := #{version := V}},
            #{version := V, action := conflict}, _Prov) -> version_conflict;
entry_state(#{state := trusted, statement := St}, Mark, _Prov) when is_map(Mark) ->
    case rank(St) < mark_rank(Mark) of
        true -> superseded;
        false -> trusted
    end;
entry_state(#{state := State}, _Mark, _Prov) -> State.

mark_entry(Entries, #{id := Id}, State) ->
    [case E of #{id := Id} -> E#{state := State}; _ -> E end || E <- Entries].

rank(#{version := V, action := publish}) -> {V, 0};
rank(#{version := V, action := withdraw}) -> {V, 2}.

mark_rank(#{version := V, action := publish}) -> {V, 0};
mark_rank(#{version := V, action := conflict}) -> {V, 1};
mark_rank(#{version := V, action := withdraw}) -> {V, 2}.

report(#{mark := Mark, provenance := Prov, origin := Origin}, State, Entries) ->
    #{state => State, origin => Origin, mark => Mark, provenance => Prov,
      statements => [statement_report(E) || E <- Entries]}.

statement_report(E) ->
    St = maps:get(statement, E, #{}),
    maps:merge(maps:with([id, state], E), maps:with([action, version, key_id, db], St)).

%% Views whose persisted state has no running design: what a decision
%% left before a crash. Their rows and state go.
sweep_orphans(#{store := Store, views := Views}) ->
    Running = [Vid || #{vid := Vid} <- maps:values(Views)],
    lists:foreach(fun({Vid, State}) ->
        case lists:member(Vid, Running) of
            true -> ok;
            false -> ok = drop_state(Store, Vid, State)
        end
    end, barrel_design_index:persisted_states(Store)).

drop_state(Store, Vid, _State) ->
    retire_view(Store, Vid).

%% Every generation of the view and its state, in one batch.
retire_view(Store, Vid) ->
    ok = barrel_design_store:write(Store,
        [{delete_range, L, U} || {L, U} <- barrel_design_index:view_ranges(Vid)]
        ++ [{delete, barrel_design_index:state_key(Vid)}]).

now_ms() -> erlang:monotonic_time(millisecond).

%%====================================================================
%% Install
%%====================================================================

do_install(Design0, Modules, #{db := Db, designs := Designs} = S) ->
    case barrel_design_manifest:normalize(Design0) of
        {error, _} = Error -> Error;
        {ok, #{name := Name, version := Ver} = Design} ->
            case maps:find(Name, Designs) of
                {ok, Design} ->
                    {ok, reply(Design, unchanged, S), S};
                {ok, #{version := Ver}} ->
                    {error, {version_conflict, Name, Ver}};
                {ok, #{version := Old}} when Old > Ver ->
                    {error, {stale_version, Name, Old}};
                _ ->
                    case check_modules(Design, Modules, Db) of
                        ok ->
                            ok = store_modules(Design, Modules, Db),
                            ok = barrel_design_catalog:put_design(Db, Design),
                            S1 = case maps:find(Name, Designs) of
                                {ok, Previous} -> upgrade(Previous, Design, S);
                                error -> start_design(Design, S)
                            end,
                            S2 = S1#{designs := Designs#{Name => Design}},
                            ok = gc_modules(S2),
                            {ok, reply(Design, installed, S2), S2};
                        {error, _} = Error ->
                            Error
                    end
            end
    end.

reply(#{name := Name, version := Ver, views := Vs}, Outcome, #{views := Views}) ->
    #{name => Name, version => Ver, outcome => Outcome,
      views => maps:map(fun(V, Def) ->
          Status = case maps:find({Name, V}, Views) of
              {ok, #{pid := Pid}} -> view_status(Pid);
              error -> #{}
          end,
          Status#{signature => binary:encode_hex(barrel_design_manifest:signature(Def), lowercase)}
      end, Vs)}.

%% A busy indexer leaves its part of the answer empty.
view_status(Pid) ->
    try barrel_design_view:status(Pid, call_timeout()) of
        St -> maps:with([generation, status, rebuilding, stalled], St)
    catch
        exit:_ -> #{}
    end.

call_timeout() -> app_env(view_call_timeout_ms, 30000).

%% Every referenced module must come with its bytes or already be
%% stored, and pass admission for every view that uses it.
check_modules(#{views := Views}, Modules, Db) ->
    Uses = [{D, E, maps:get(max_memory_pages, L), map}
            || #{map := #{module := D, export := E}, limits := L} <- maps:values(Views)]
        ++ [{D, E, maps:get(max_memory_pages, L), reduce}
            || #{reduce := #{module := D, export := E}, limits := L} <- maps:values(Views)],
    lists:foldl(fun({D, Export, Pages, Role}, ok) ->
                        case module_source(D, Modules, Db) of
                            {ok, Bytes} ->
                                case barrel_design_module:check_bytes(
                                         Bytes, D, #{export => Export, max_memory_pages => Pages,
                                                     role => Role}) of
                                    {ok, _} -> ok;
                                    {error, _} = E -> E
                                end;
                            error -> {error, {missing_module, binary:encode_hex(D, lowercase)}}
                        end;
                   (_, Error) -> Error
                end, ok, Uses).

module_source(D, Modules, Db) ->
    case maps:find(D, Modules) of
        {ok, Bytes} when is_binary(Bytes) -> {ok, Bytes};
        _ ->
            case barrel_design_catalog:module_bytes(Db, D) of
                {ok, Bytes} -> {ok, Bytes};
                {error, _} -> error
            end
    end.

store_modules(Design, Modules, Db) ->
    lists:foreach(fun(D) ->
        case maps:find(D, Modules) of
            {ok, Bytes} -> ok = barrel_design_catalog:put_module(Db, D, Bytes);
            error -> ok
        end
    end, barrel_design_manifest:modules(Design)).

%% Drop module bytes nothing can run any more: not an installed design,
%% not a generation a view still serves or builds (an upgrade keeps the
%% old one until the new one has caught up), not an open cursor.
gc_modules(#{db := Db, designs := Designs, views := Views, store := Store}) ->
    Gens = lists:append([[Def || #{def := Def} <- [maps:get(current, St), maps:get(building, St)]]
                         || #{vid := Vid} <- maps:values(Views),
                            {ok, St} <- [barrel_design_index:read_state(Store, Vid)]]),
    Used = lists:usort(lists:append([barrel_design_manifest:modules(D) || D <- maps:values(Designs)]
                                    ++ [barrel_design_manifest:view_modules(Def) || Def <- Gens]
                                    ++ [barrel_design_cursor:modules(Db)])),
    {ok, Stored} = barrel_design_catalog:modules(Db),
    [ok = barrel_design_catalog:delete_module(Db, D) || D <- Stored, not lists:member(D, Used)],
    ok.

%% A name that starts running gets its activation (the same one across
%% upgrades), which tags every guest job of its views and reads.
start_design(#{name := Name, version := Ver, views := Vs}, #{db := Db, activations := Acts} = S) ->
    {ok, A} = barrel_design_slots:activate(Db, Name),
    S1 = S#{activations := Acts#{Name => A}},
    maps:fold(fun(V, Def, Acc) -> start_view(Name, V, Def, Ver, Acc) end, S1, Vs).

%% A view with a live indexer keeps it: there is one writer per view. A
%% pending restart of the view is dropped either way.
start_view(Name, V, Def, Ver, #{db := Db, store := Store, instance := Inst, views := Views,
                               restarts := Restarts, activations := Acts} = S0) ->
    Key = {Name, V},
    S = S0#{restarts := maps:remove(Key, Restarts)},
    case maps:find(Key, Views) of
        {ok, #{pid := Live}} when is_pid(Live) ->
            case is_process_alive(Live) of
                true -> S;
                false -> start_view(Name, V, Def, Ver, S#{views := maps:remove(Key, Views)})
            end;
        _ ->
            {ok, Pid} = barrel_design_view:start_link(
                #{db => Db, store => Store, design => Name, view => V, instance => Inst,
                  def => Def, signature => barrel_design_manifest:signature(Def), version => Ver,
                  activation => maps:get(Name, Acts, none)}),
            S#{views := Views#{Key => #{pid => Pid, vid => barrel_design_index:view_id(Name, V)}}}
    end.

%% Same-named views get the new definition (kept or rebuilt by their
%% indexer); removed views stop and lose their rows; new views start.
upgrade(#{name := Name, views := OldVs}, #{views := NewVs, version := Ver}, #{views := Views} = S) ->
    S1 = maps:fold(fun(V, _Def, Acc) ->
        case maps:is_key(V, NewVs) of
            true -> Acc;
            false -> drop_view(Name, V, Acc)
        end
    end, S, OldVs),
    maps:fold(fun(V, Def, Acc) ->
        case maps:find({Name, V}, Views) of
            {ok, #{pid := Pid}} ->
                try barrel_design_view:set_definition(
                        Pid, Def, barrel_design_manifest:signature(Def), Ver, call_timeout()) of
                    {ok, _} -> Acc
                catch
                    exit:_ ->
                        %% dead, or alive and too slow to answer: a slow one
                        %% could apply the queued change later, so it is
                        %% stopped and gone before its replacement starts
                        stop_pid(Pid),
                        #{views := Vs} = Acc,
                        start_view(Name, V, Def, Ver, Acc#{views := maps:remove({Name, V}, Vs)})
                end;
            error ->
                start_view(Name, V, Def, Ver, Acc)
        end
    end, S1, NewVs).

stop_design(#{name := Name, views := Vs}, S) ->
    maps:fold(fun(V, _Def, Acc) -> drop_view(Name, V, Acc) end, S, Vs).

%% The view's storage goes whether or not an indexer runs (one may be
%% dead with its restart pending), and that restart is dropped.
drop_view(Name, V, #{views := Views, store := Store, restarts := Restarts} = S) ->
    Key = {Name, V},
    S1 = case maps:take(Key, Views) of
        {#{pid := Pid}, Rest} -> stop_pid(Pid), S#{views := Rest};
        error -> S
    end,
    ok = retire_view(Store, barrel_design_index:view_id(Name, V)),
    S1#{restarts := maps:remove(Key, Restarts)}.

%% Readers find the store and the indexers here without a call.
publish(#{db := Db, store := Store, instance := Inst, views := Views, designs := Designs,
          activations := Acts}) ->
    true = ets:insert(?TABLE, {Db, #{pid => self(), store => Store, instance => Inst,
                                     views => Views, designs => Designs, activations => Acts}}),
    ok.

app_env(Key, Default) ->
    application:get_env(barrel_design, Key, Default).
