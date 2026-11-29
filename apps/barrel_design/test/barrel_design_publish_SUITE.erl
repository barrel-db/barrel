%% Signed publication across nodes, over TCP and QUIC distribution: two
%% publishers (keys k1, k2), two receivers trusting both, one trusting
%% nothing. Nothing is installed or queried by hand on a receiver: what
%% it runs comes from the statements it pulls and its own policy.
-module(barrel_design_publish_SUITE).

-export([all/0, groups/0, init_per_suite/1, end_per_suite/1, init_per_group/2,
         end_per_group/2, init_per_testcase/2, end_per_testcase/2]).
-export([carrier_in_use/1, untrusted_inactive/1, trusted_activates/1, name_scope_refused/1,
         source_db_refused/1, attachment_alone_wakes/1, tampered_attachment/1,
         later_version_wins/1, conflict_any_order/1, withdraw_never_rolls_back/1,
         withdraw_and_newer_publish/1, interrupted_withdrawal/1, decisions_are_durable/1,
         late_conflict_after_accept/1, narrowed_policy_stops/1, provenance_survives_prune/1,
         overwrite_is_removal/1, outside_may_sign/1, statements_never_mapped/1,
         publish_retry_completes/1, local_install_wins/1, revocation_stops_reads/1]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-define(SELECT, <<"SELECT * FROM db WHERE type = 'sale'">>).

cases() ->
    [carrier_in_use, untrusted_inactive, trusted_activates, name_scope_refused,
     source_db_refused, attachment_alone_wakes, tampered_attachment, later_version_wins,
     conflict_any_order, withdraw_never_rolls_back, withdraw_and_newer_publish,
     interrupted_withdrawal, decisions_are_durable, late_conflict_after_accept,
     narrowed_policy_stops, provenance_survives_prune, overwrite_is_removal,
     outside_may_sign, statements_never_mapped, publish_retry_completes, local_install_wins,
     revocation_stops_reads].

all() -> [{group, tcp}, {group, quic}].

groups() -> [{tcp, [], cases()}, {quic, [], cases()}].

init_per_suite(Config) ->
    Wat = barrel_design_test_util:guest("by_customer.wat"),
    {ok, D, _} = barrel_design:module({wat, Wat}),
    RWat = barrel_design_test_util:guest("reducers.wat"),
    {ok, R, _} = barrel_design:module({wat, RWat}),
    [{wat, Wat}, {digest, D}, {rwat, RWat}, {rdigest, R} | Config].

end_per_suite(_Config) ->
    ok.

init_per_group(Carrier, Config) ->
    Dir = filename:join(?config(priv_dir, Config), atom_to_list(Carrier)),
    ok = filelib:ensure_path(Dir),
    {Pub1, Priv1} = crypto:generate_key(eddsa, ed25519),
    {Pub2, Priv2} = crypto:generate_key(eddsa, ed25519),
    K1 = filename:join(Dir, "k1.key"),
    K2 = filename:join(Dir, "k2.key"),
    ok = file:write_file(K1, Priv1),
    ok = file:write_file(K2, binary:encode_hex(Priv2, lowercase)),
    Trust = [#{key_id => <<"k1">>, public_key => Pub1}, #{key_id => <<"k2">>, public_key => Pub2}],
    Peers = barrel_design_peer:start(Carrier, "pub_" ++ atom_to_list(Carrier), [
        {p1, #{publisher => #{key_id => <<"k1">>, private_key => {file, K1},
                              may_sign => #{all => all}}}},
        {p2, #{publisher => #{key_id => <<"k2">>, private_key => {file, K2},
                              may_sign => #{all => all}}}},
        {r1, #{published => #{trust => Trust}}},
        {r2, #{published => #{trust => Trust}}},
        {r0, #{}}], Dir),
    persistent_term:put({?MODULE, Carrier}, Peers),
    [{carrier, Carrier}, {trust, Trust}, {pub1, Pub1} | Config].

end_per_group(Carrier, _Config) ->
    barrel_design_peer:stop(persistent_term:get({?MODULE, Carrier})),
    _ = persistent_term:erase({?MODULE, Carrier}),
    ok.

init_per_testcase(Case, Config) ->
    [{db, atom_to_binary(Case)}, {case_name, Case} | Config].

end_per_testcase(_Case, Config) ->
    [try on(P, meck, unload, []) catch _:_ -> ok end || P <- maps:values(peers(Config))],
    ok.

%%====================================================================
%% Helpers
%%====================================================================

peers(Config) -> persistent_term:get({?MODULE, ?config(carrier, Config)}).

peer(Config, Label) -> maps:get(Label, peers(Config)).

%% A restarted peer replaces the old one for the following cases. It is
%% handed back once it reaches every other peer again, so no replication
%% starts before its distribution connections are up.
restart(Config, Label) ->
    All = peers(Config),
    New = barrel_design_peer:restart(maps:get(Label, All), All),
    persistent_term:put({?MODULE, ?config(carrier, Config)}, All#{Label => New}),
    [ok = until(fun() -> on(New, net_adm, ping, [barrel_design_peer:node(P)]) =:= pong end)
     || {L, P} <- maps:to_list(All), L =/= Label],
    New.

on(P, M, F, A) -> barrel_design_peer:call(P, M, F, A).

design(Config, Name, Version, Select) ->
    #{name => Name, version => Version, views => #{<<"by_customer">> => #{
        select => Select,
        map => #{module => ?config(digest, Config),
                 fields => [{[<<"customer">>], text}, {[<<"cents">>], i64}]},
        key => #{type => text}, value => #{type => i64}, reduce => '_sum'}}}.

modules(Config) -> #{?config(digest, Config) => {wat, ?config(wat, Config)}}.

sale(I) ->
    #{<<"id">> => integer_to_binary(I), <<"type">> => <<"sale">>,
      <<"customer">> => lists:nth(1 + I rem 3, [<<"Ada">>, <<"Bea">>, <<"Cy">>]),
      <<"cents">> => I}.

create(P, Db) ->
    _ = on(P, barrel_docdb, delete_db, [Db]),
    {ok, _} = on(P, barrel_docdb, create_db, [Db]),
    [{ok, _} | _] = on(P, barrel_docdb, put_docs, [Db, [sale(I) || I <- lists:seq(1, 30)]]),
    ok.

publish(Config, P, Db, Design) ->
    on(P, barrel_design, install, [Db, Design, modules(Config), #{publish => true}]).

%% A one-shot pull of the publisher's database into the receiver's.
pull(R, P, Db) ->
    {ok, Task} = on(R, barrel_rep_tasks, start_task,
                    [#{source => Db, target => #{node => barrel_design_peer:node(P), db => Db},
                       direction => pull, mode => one_shot}]),
    ok = until(fun() ->
        case on(R, barrel_rep_tasks, get_task, [Task]) of
            {ok, #{status := completed}} -> true;
            {ok, #{status := failed} = T} -> error({pull_failed, T});
            _ -> false
        end
    end).

report(R, Db, Name) ->
    case on(R, barrel_design, published, [Db]) of
        {ok, #{Name := Entry}} -> Entry;
        {ok, _} -> #{state => none}
    end.

wait_state(R, Db, Name, State) ->
    ok = until(fun() -> maps:get(state, report(R, Db, Name)) =:= State end).

totals(P, Db, Name) ->
    case on(P, barrel_design, query, [Db, {Name, <<"by_customer">>},
                                      #{group_level => exact, freshness => stale}]) of
        {ok, G, _} -> G;
        Other -> Other
    end.

wait_totals(R, P, Db, Name) ->
    ok = until(fun() ->
        case totals(R, Db, Name) of
            [_ | _] = G -> G =:= totals(P, Db, Name);
            _ -> false
        end
    end).

%% Waits on a condition for up to 120 s: replication and policy decisions
%% on a loaded host take longer than on an idle one.
until(Fun) -> until(Fun, 1200).
until(_Fun, 0) -> {error, timeout};
until(Fun, N) ->
    case try Fun() catch _:_ -> false end of
        true -> ok;
        _ -> timer:sleep(100), until(Fun, N - 1)
    end.

%%====================================================================
%% Cases
%%====================================================================

carrier_in_use(Config) ->
    [?assertEqual(?config(carrier, Config), barrel_design_peer:carrier(P))
     || P <- maps:values(peers(Config))].

untrusted_inactive(Config) ->
    [P1, R0] = [peer(Config, L) || L <- [p1, r0]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R0, Db),
    {ok, #{state := active}} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R0, P1, Db),
    ok = until(fun() ->
        #{statements := [#{state := untrusted}]} = report(R0, Db, <<"d">>), true end),
    {ok, #{}} = on(R0, barrel_design, list, [Db]),
    {error, {unknown_view, _, _}} = on(R0, barrel_design, query, [Db, {<<"d">>, <<"by_customer">>}, #{}]).

trusted_activates(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, #{state := active}} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    ok = wait_totals(R1, P1, Db, <<"d">>),
    #{origin := published, provenance := #{key_id := <<"k1">>, source_db := Db}} =
        report(R1, Db, <<"d">>).

name_scope_refused(Config) ->
    scoped(Config, #{names => [<<"other">>]}).

source_db_refused(Config) ->
    scoped(Config, #{dbs => [<<"elsewhere">>]}).

scoped(Config, Scope) ->
    [P1, R0] = [peer(Config, L) || L <- [p1, r0]],
    Db = ?config(db, Config),
    ok = barrel_design_peer:set_env(R0, published,
                                    #{trust => [maps:merge(#{key_id => <<"k1">>,
                                                             public_key => ?config(pub1, Config)},
                                                           Scope)]}),
    try
        ok = create(P1, Db), ok = create(R0, Db),
        {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
        ok = pull(R0, P1, Db),
        ok = until(fun() ->
            #{statements := [#{state := refused_by_policy}]} = report(R0, Db, <<"d">>), true end),
        {ok, #{}} = on(R0, barrel_design, list, [Db])
    after
        barrel_design_peer:set_env(R0, published, #{})
    end.

%% The statement arrives without its module; the attachment alone, with
%% no other write, makes the receiver install it.
attachment_alone_wakes(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, #{statement := Id}} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    {ok, Doc} = on(P1, barrel_docdb, get_doc, [Db, Id]),
    {ok, _} = on(R1, barrel_docdb, put_doc, [Db, maps:without([<<"_rev">>, <<"_attachments">>], Doc)]),
    ok = wait_state(R1, Db, <<"d">>, waiting_for_modules),
    D = ?config(digest, Config),
    Name = barrel_design_statement:attachment_name(D),
    {ok, Bytes} = on(P1, barrel_docdb, get_attachment, [Db, Id, Name]),
    {ok, _} = on(R1, barrel_docdb, put_attachment, [Db, Id, Name, Bytes]),
    ok = wait_state(R1, Db, <<"d">>, active).

tampered_attachment(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, #{statement := Id}} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    {ok, Doc} = on(P1, barrel_docdb, get_doc, [Db, Id]),
    {ok, _} = on(R1, barrel_docdb, put_doc, [Db, maps:without([<<"_rev">>, <<"_attachments">>], Doc)]),
    Name = barrel_design_statement:attachment_name(?config(digest, Config)),
    {ok, _} = on(R1, barrel_docdb, put_attachment, [Db, Id, Name, <<"(module)">>]),
    ok = until(fun() ->
        #{statements := [#{state := digest_mismatch}]} = report(R1, Db, <<"d">>), true end),
    {ok, #{}} = on(R1, barrel_design, list, [Db]).

later_version_wins(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 2, ?SELECT)),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 3, <<?SELECT/binary, " AND cents > 3">>)),
    ok = pull(R1, P1, Db),
    ok = until(fun() -> #{state := active, mark := #{version := 3}} = report(R1, Db, <<"d">>), true end).

%% Two trusted publications of v3 with different manifests, received in
%% opposite orders by two receivers and all at once by a fresh database:
%% all three end in the conflict, which survives a restart; a v4 clears
%% it everywhere.
conflict_any_order(Config) ->
    [P1, P2, R1, R2] = [peer(Config, L) || L <- [p1, p2, r1, r2]],
    Db = ?config(db, Config),
    Fresh = <<Db/binary, "_fresh">>,
    [ok = create(P, X) || P <- [P1, P2, R1, R2], X <- [Db]],
    ok = create(R2, Fresh),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 3, ?SELECT)),
    {ok, _} = publish(Config, P2, Db, design(Config, <<"d">>, 3, <<?SELECT/binary, " AND cents > 3">>)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    ok = pull(R1, P2, Db),
    ok = pull(R2, P2, Db),
    ok = wait_state(R2, Db, <<"d">>, active),
    ok = pull(R2, P1, Db),
    %% P1 holds both statements (k2 is not its key: it stays active), and
    %% the fresh database gets both before it decides
    ok = pull(P1, P2, Db),
    ok = until(fun() -> length(stmts(P1, Db)) =:= 2 end),
    ok = pull_into(R2, P1, Db, Fresh),
    [ok = wait_state(R, X, <<"d">>, version_conflict) || {R, X} <- [{R1, Db}, {R2, Db}, {R2, Fresh}]],
    {error, {unknown_view, _, _}} = on(R1, barrel_design, query, [Db, {<<"d">>, <<"by_customer">>}, #{}]),
    R1b = restart(Config, r1),
    {ok, _} = on(R1b, barrel_docdb, create_db, [Db]),
    ok = wait_state(R1b, Db, <<"d">>, version_conflict),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 4, ?SELECT)),
    ok = pull(R1b, P1, Db), ok = pull(R2, P1, Db), ok = pull_into(R2, P1, Db, Fresh),
    [ok = until(fun() -> #{state := active, mark := #{version := 4}} = report(R, X, <<"d">>), true end)
     || {R, X} <- [{R1b, Db}, {R2, Db}, {R2, Fresh}]],
    ok = wait_totals(R1b, P1, Db, <<"d">>),
    ok = wait_totals(R2, P1, Db, <<"d">>).

stmts(P, Db) ->
    {ok, Ids} = on(P, barrel_docdb, fold_docs, [Db, fun(#{<<"id">> := Id}, Acc) -> {ok, [Id | Acc]} end,
                                                [], #{id_prefix => <<"barrel_design:">>}]),
    Ids.

pull_into(R, P, SrcDb, Db) ->
    {ok, Task} = on(R, barrel_rep_tasks, start_task,
                    [#{source => Db, target => #{node => barrel_design_peer:node(P), db => SrcDb},
                       direction => pull, mode => one_shot}]),
    ok = until(fun() ->
        case on(R, barrel_rep_tasks, get_task, [Task]) of
            {ok, #{status := completed}} -> true;
            {ok, #{status := failed} = T} -> error({pull_failed, T});
            _ -> false
        end
    end).

%% Withdraw-2 after publish-1 and publish-2: the receiver withdraws, a
%% restarted one stays withdrawn, a fresh database receiving all three
%% at once withdraws too, and the older publication never comes back.
withdraw_never_rolls_back(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    Fresh = <<Db/binary, "_fresh">>,
    ok = create(P1, Db), ok = create(R1, Db), ok = create(R1, Fresh),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 2, <<?SELECT/binary, " AND cents > 1">>)),
    ok = pull(R1, P1, Db),
    ok = until(fun() -> #{mark := #{version := 2}} = report(R1, Db, <<"d">>), true end),
    ok = on(P1, barrel_design, uninstall, [Db, <<"d">>, #{withdraw => true}]),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, withdrawn),
    R1b = restart(Config, r1),
    [{ok, _} = on(R1b, barrel_docdb, create_db, [X]) || X <- [Db, Fresh]],
    ok = wait_state(R1b, Db, <<"d">>, withdrawn),
    ok = pull_into(R1b, P1, Db, Fresh),
    ok = wait_state(R1b, Fresh, <<"d">>, withdrawn),
    {ok, #{}} = on(R1b, barrel_design, list, [Db]).

withdraw_and_newer_publish(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = on(P1, barrel_design, uninstall, [Db, <<"d">>, #{withdraw => true}]),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 2, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = until(fun() -> #{state := active, mark := #{version := 2}} = report(R1, Db, <<"d">>), true end).

%% The receiver dies right after writing the withdrawal, before its views
%% stop: on restart the views and rows are gone.
interrupted_withdrawal(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    ok = wait_totals(R1, P1, Db, <<"d">>),
    ok = on(R1, meck, new, [barrel_design_catalog, [passthrough, no_link]]),
    ok = on(R1, meck, expect, [barrel_design_catalog, put_record,
        fun(D, N, #{status := withdrawn} = Rec) ->
                ok = meck:passthrough([D, N, Rec]),
                exit(kill);
           (D, N, Rec) -> meck:passthrough([D, N, Rec])
        end]),
    ok = on(P1, barrel_design, uninstall, [Db, <<"d">>, #{withdraw => true}]),
    ok = pull(R1, P1, Db),
    ok = until(fun() ->
        {ok, #{status := withdrawn}} = on(R1, barrel_design_catalog, record, [Db, <<"d">>]), true end),
    ok = on(R1, meck, unload, [barrel_design_catalog]),
    ok = wait_state(R1, Db, <<"d">>, withdrawn),
    ok = until(fun() ->
        {ok, #{store := Store}} = on(R1, barrel_design_dbs, lookup, [Db]),
        on(R1, barrel_design_index, persisted_states, [Store]) =:= []
    end).

%% Every decision is written with sync.
decisions_are_durable(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    ok = on(R1, meck, new, [barrel_docdb, [passthrough, no_link]]),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    Writes = [Opts || {_, {barrel_docdb, put_local_doc, [_, <<"barrel_design/design/", _/binary>>, _, Opts]}, _}
                          <- on(R1, meck, history, [barrel_docdb])],
    ?assertMatch([_ | _], Writes),
    [?assertEqual(#{sync => true}, O) || O <- Writes],
    ok = on(R1, meck, unload, [barrel_docdb]).

late_conflict_after_accept(Config) ->
    [P1, P2, R1] = [peer(Config, L) || L <- [p1, p2, r1]],
    Db = ?config(db, Config),
    [ok = create(P, Db) || P <- [P1, P2, R1]],
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    {ok, _} = publish(Config, P2, Db, design(Config, <<"d">>, 1, <<?SELECT/binary, " AND cents > 9">>)),
    ok = pull(R1, P2, Db),
    ok = wait_state(R1, Db, <<"d">>, version_conflict).

narrowed_policy_stops(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    Trust = ?config(trust, Config),
    ok = barrel_design_peer:set_env(R1, published, #{trust => [T || #{key_id := K} = T <- Trust,
                                                                     K =/= <<"k1">>]}),
    try
        ok = wait_state(R1, Db, <<"d">>, refused_by_policy),
        {error, {unknown_view, _, _}} = on(R1, barrel_design, query, [Db, {<<"d">>, <<"by_customer">>}, #{}]),
        ok = barrel_design_peer:set_env(R1, published, #{trust => Trust}),
        ok = wait_state(R1, Db, <<"d">>, active)
    after
        barrel_design_peer:set_env(R1, published, #{trust => Trust})
    end.

%% After acceptance the statement is deleted and the policy narrowed to
%% another source database: the record alone decides, and the design
%% stops.
provenance_survives_prune(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, #{statement := Id}} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    {ok, _} = on(R1, barrel_docdb, delete_doc, [Db, Id]),
    #{statements := []} = report(R1, Db, <<"d">>),
    #{state := active} = report(R1, Db, <<"d">>),
    Trust = ?config(trust, Config),
    ok = barrel_design_peer:set_env(R1, published,
                                    #{trust => [T#{dbs => [<<"elsewhere">>]} || T <- Trust]}),
    try
        ok = wait_state(R1, Db, <<"d">>, refused_by_policy)
    after
        barrel_design_peer:set_env(R1, published, #{trust => Trust})
    end.

%% An edit of an accepted statement removes its signed body: the
%% receiver that accepted keeps it, a fresh database sees none.
overwrite_is_removal(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    Fresh = <<Db/binary, "_fresh">>,
    ok = create(P1, Db), ok = create(R1, Db), ok = create(R1, Fresh),
    {ok, #{statement := Id}} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    {ok, Doc} = on(P1, barrel_docdb, get_doc, [Db, Id]),
    {ok, _} = on(P1, barrel_docdb, put_doc, [Db, Doc#{<<"version">> => 99}]),
    ok = pull(R1, P1, Db),
    ok = pull_into(R1, P1, Db, Fresh),
    #{state := active} = report(R1, Db, <<"d">>),
    %% the fresh database holds only the edit, which names no statement
    ok = until(fun() ->
        {ok, #{undefined := #{statements := [#{state := malformed}]}} = Rep} =
            on(R1, barrel_design, published, [Fresh]),
        not maps:is_key(<<"d">>, Rep)
    end),
    {ok, #{}} = on(R1, barrel_design, list, [Fresh]).

outside_may_sign(Config) ->
    P1 = peer(Config, p1),
    Db = ?config(db, Config),
    ok = create(P1, Db),
    Publisher = on(P1, application, get_env, [barrel_design, publisher, #{}]),
    ok = barrel_design_peer:set_env(P1, publisher, Publisher#{may_sign => #{<<"other_db">> => all}}),
    try
        {error, not_allowed_to_publish} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT))
    after
        barrel_design_peer:set_env(P1, publisher, Publisher)
    end.

statements_never_mapped(Config) ->
    P1 = peer(Config, p1),
    Db = ?config(db, Config),
    ok = create(P1, Db),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    All = #{name => <<"all">>, version => 1, views => #{<<"by_customer">> => #{
              select => <<"SELECT * FROM db">>,
              key => #{path => [<<"id">>], type => text},
              value => #{path => [<<"id">>], type => any}, reduce => '_count'}}},
    {ok, _} = on(P1, barrel_design, install, [Db, All, #{}]),
    ok = until(fun() ->
        {ok, [#{value := N}], _} = on(P1, barrel_design, query,
                                      [Db, {<<"all">>, <<"by_customer">>}, #{}]),
        N =:= 30
    end).

%% The first attempt fails after the statement is written: the retry has
%% the same id and completes it, and the receiver installs it.
publish_retry_completes(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    ok = on(P1, meck, new, [barrel_docdb, [passthrough, no_link]]),
    ok = on(P1, meck, expect, [barrel_docdb, put_attachment, 5, {error, injected}]),
    {error, injected} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    [Id] = stmts(P1, Db),
    ok = on(P1, meck, unload, [barrel_docdb]),
    {ok, #{statement := Id, state := active}} =
        publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active).

local_install_wins(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    {ok, _} = on(R1, barrel_design, install, [Db, design(Config, <<"d">>, 7, ?SELECT), modules(Config)]),
    {ok, _} = publish(Config, P1, Db, design(Config, <<"d">>, 1, ?SELECT)),
    ok = pull(R1, P1, Db),
    ok = until(fun() ->
        #{state := local_install, statements := [#{state := local_install}]} = report(R1, Db, <<"d">>),
        true
    end),
    {ok, #{<<"d">> := #{version := 7}}} = on(R1, barrel_design, list, [Db]).

%% A read pinned to a published design with a Wasm reducer: once the
%% policy refuses the design, its next page is stale and no guest call
%% runs for it.
revocation_stops_reads(Config) ->
    [P1, R1] = [peer(Config, L) || L <- [p1, r1]],
    Db = ?config(db, Config),
    ok = create(P1, Db), ok = create(R1, Db),
    R = ?config(rdigest, Config),
    Design = #{name => <<"d">>, version => 1, views => #{<<"by_customer">> => #{
        select => ?SELECT, key => #{path => [<<"customer">>], type => text},
        value => #{path => [<<"cents">>], type => i64},
        reduce => #{module => R, export => <<"reduce">>, value => #{type => i64}}}}},
    {ok, _} = on(P1, barrel_design, install, [Db, Design, #{R => {wat, ?config(rwat, Config)}},
                                              #{publish => true}]),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    View = {<<"d">>, <<"by_customer">>},
    ok = until(fun() ->
        {ok, [_], #{continuation := _}} = on(R1, barrel_design, query,
                                             [Db, View, #{group_level => exact, limit => 1}]),
        true
    end),
    {ok, _, #{continuation := C0}} = on(R1, barrel_design, query, [Db, View, #{group_level => exact,
                                                                               limit => 1}]),
    Trust = ?config(trust, Config),
    %% the peers cannot send to this node: their messages go to a
    %% collector on R1, read over rpc
    C = on(R1, barrel_design_test_util, start_collector, []),
    Got = fun(Match) ->
        ok = until(fun() ->
            lists:any(Match, on(R1, barrel_design_test_util, collected, [C]))
        end),
        hd([M || M <- on(R1, barrel_design_test_util, collected, [C]), Match(M)])
    end,
    Read = [Db, View, #{group_level => exact, timeout_ms => 20000}],
    %% one read with its reducer job bound, held before the job starts
    ok = on(R1, barrel_design_test_util, hold, [C, #{bind => 1}]),
    Bound = on(R1, barrel_design_test_util, spawn_reader, [C, barrel_design, query, Read]),
    {held, bind, Bound, Job} = Got(fun({held, bind, P, _}) -> P =:= Bound; (_) -> false end),
    %% another one waiting while every slot of the node is taken
    #{node_max := Max, node := Used} = on(R1, barrel_design_slots, info, []),
    Holders = on(R1, barrel_design_test_util, hold_slots, [<<"holder">>, Max - Used]),
    Waiting = on(R1, barrel_design_test_util, spawn_reader, [C, barrel_design, query, Read]),
    ok = until(fun() -> on(R1, barrel_design_test_util, waiting_for_slot, [Waiting]) end),
    ok = barrel_design_peer:set_env(R1, published, #{trust => []}),
    Answer = fun(Reader) ->
        {read, Reader, R0} = Got(fun({read, P, _}) -> P =:= Reader; (_) -> false end),
        R0
    end,
    try
        ok = wait_state(R1, Db, <<"d">>, refused_by_policy),
        ?assertNot(on(R1, erlang, is_process_alive, [Job])),
        Calls = on(R1, barrel_design_test_util, guest_calls, []),
        {error, stale_cursor} = on(R1, barrel_design, query, [Db, View, #{group_level => exact,
                                                                          limit => 1,
                                                                          continuation => C0}]),
        ?assertEqual({error, {unknown_view, <<"d">>, <<"by_customer">>}}, Answer(Waiting)),
        _ = on(R1, erlang, send, [Bound, go]),
        ?assertEqual({error, {unknown_view, <<"d">>, <<"by_customer">>}}, Answer(Bound)),
        ?assertEqual(Calls, on(R1, barrel_design_test_util, guest_calls, []))
    after
        _ = on(R1, barrel_design_test_util, release_slots, [Holders]),
        _ = on(R1, barrel_design_test_util, unhold, []),
        barrel_design_peer:set_env(R1, published, #{trust => Trust})
    end,
    %% a later trusted publication activates and reads
    {ok, _} = on(P1, barrel_design, install, [Db, Design#{version => 3},
                                              #{R => {wat, ?config(rwat, Config)}},
                                              #{publish => true}]),
    ok = pull(R1, P1, Db),
    ok = wait_state(R1, Db, <<"d">>, active),
    ok = until(fun() ->
        {ok, [_ | _], _} = on(R1, barrel_design, query, [Db, View, #{group_level => exact}]),
        true
    end).
