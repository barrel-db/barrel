%% @doc Published designs: the node's policy, the statements a database
%% holds, their states, and which one a name follows.
%%
%% Policy, from barrel_design's env:
%% <ul>
%% <li>`published => #{accept_dbs => all | [Db], trust => [#{key_id,
%%     public_key, names => all | [Name], dbs => all | [SourceDb]}]}':
%%     the keys this node accepts statements from, each scoped to names
%%     and to source databases, and the receiving databases that accept
%%     any. A node also trusts its own `publisher' key for statements
%%     signed for the same database.</li>
%% <li>`publisher => #{key_id, private_key => {file, Path} | Bytes,
%%     may_sign => #{Db | all => all | [Name]}}': the key this node signs
%%     with, and which names it signs for which database.</li>
%% </ul>
%%
%% Statements rank by `(version, action)', `publish < conflict <
%% withdraw' at one version. A name follows the maximum of its accepted
%% mark and every trusted, valid statement received so far; two trusted
%% publications of the same version with different manifests make it
%% `conflict(N)', which only a statement ranked above N clears. A mark
%% never goes down, so a restarted receiver never goes back.
-module(barrel_design_publish).

-export([policy/0, statements/2, decide/3, trusted_now/3, may_sign/3, signing_key/0,
         module_bytes/2]).

-define(PREFIX, <<"barrel_design:">>).

-type entry() :: map().
-export_type([entry/0]).

%%====================================================================
%% Policy
%%====================================================================

-spec policy() -> map().
policy() ->
    Published = application:get_env(barrel_design, published, #{}),
    Trust = [normalize_trust(T) || T <- maps:get(trust, Published, [])],
    Self = case signing_key() of
        {ok, KeyId, Priv} -> [#{key_id => KeyId, public_key => barrel_design_statement:public_key(Priv),
                                self => true}];
        _ -> []
    end,
    #{accept_dbs => maps:get(accept_dbs, Published, all), trust => Trust, self => Self}.

normalize_trust(#{key_id := K, public_key := P} = T) ->
    #{key_id => K, public_key => key_bytes(P), names => maps:get(names, T, all),
      dbs => maps:get(dbs, T, all)}.

key_bytes(<<_:32/binary>> = K) -> K;
key_bytes(Hex) when is_binary(Hex), byte_size(Hex) =:= 64 -> binary:decode_hex(Hex);
key_bytes(Hex) when is_list(Hex) -> key_bytes(list_to_binary(Hex)).

%% @doc This node's signing key: `{ok, KeyId, PrivateKey}'.
-spec signing_key() -> {ok, binary(), binary()} | none.
signing_key() ->
    case application:get_env(barrel_design, publisher, undefined) of
        #{key_id := KeyId, private_key := {file, Path}} ->
            case file:read_file(Path) of
                {ok, <<Raw:32/binary>>} -> {ok, KeyId, Raw};
                {ok, Text} ->
                    case string:trim(Text) of
                        Hex when byte_size(Hex) =:= 64 -> {ok, KeyId, binary:decode_hex(Hex)};
                        _ -> none
                    end;
                {error, _} -> none
            end;
        #{key_id := KeyId, private_key := Key} when is_binary(Key) ->
            {ok, KeyId, key_bytes(Key)};
        _ ->
            none
    end.

%% @doc Whether this node signs name `Name' for database `Db'.
-spec may_sign(binary(), binary(), map()) -> boolean().
may_sign(Db, Name, Publisher) ->
    MaySign = maps:get(may_sign, Publisher, #{}),
    Allowed = fun(all) -> true;
                 (Names) when is_list(Names) -> lists:member(Name, Names);
                 (_) -> false
              end,
    Allowed(maps:get(Db, MaySign, none)) orelse Allowed(maps:get(all, MaySign, none)).

%% @doc Whether the policy still accepts what an accepted publication
%% was signed with: checked again from its provenance alone, so it holds
%% after the statement itself is gone.
-spec trusted_now(binary(), map(), map()) -> boolean().
trusted_now(Db, #{key_id := KeyId, source_db := Source, name := Name}, Policy) ->
    accepts(Db, Policy) andalso
        lists:any(fun(T) -> in_scope(T, Name, Source, Db) end, keys(KeyId, Policy)).

%%====================================================================
%% Statements
%%====================================================================

%% @doc Every statement of the database, from the live versions of each
%% `barrel_design:' document, deleted winners included: a live signed
%% version can sit behind a deleted one. Each entry has its state under
%% the policy (`trusted' still to be ordered, or why it is not).
%% A database that closed meanwhile answers its error.
-spec statements(binary(), map()) -> {ok, [entry()]} | {error, term()}.
statements(Db, Policy) ->
    case barrel_docdb:fold_docs(Db, fun(#{<<"id">> := Id}, Acc) -> {ok, [Id | Acc]};
                                       (_, Acc) -> {ok, Acc} end, [],
                                #{id_prefix => ?PREFIX, include_deleted => true}) of
        {ok, L} -> {ok, lists:append([versions(Db, Id, Policy) || Id <- lists:reverse(L)])};
        {error, _} = Error -> Error
    end.

versions(Db, Id, Policy) ->
    case barrel_docdb:get_doc_state(Db, Id) of
        {ok, #{bodies := Bodies}} ->
            [evaluate(Db, Id, Body, Policy) || Body <- maps:values(Bodies), is_map(Body)];
        _ ->
            []
    end.

evaluate(Db, Id, Body, Policy) ->
    case barrel_design_statement:parse(Body#{<<"id">> => Id}) of
        {error, malformed} ->
            #{id => Id, state => malformed};
        {ok, #{statement := St, payload := Payload, signature := Sig, manifest_body := MBody}} ->
            #{key_id := KeyId, name := Name, db := Source} = St,
            Base = #{id => Id, statement => St, payload_digest => barrel_design_statement:digest(Payload)},
            Keys = keys(KeyId, Policy),
            Verified = [T || T <- Keys,
                             barrel_design_statement:verify(Payload, Sig, maps:get(public_key, T))],
            if
                Keys =:= [] -> Base#{state => untrusted};
                Verified =:= [] -> Base#{state => bad_signature};
                true ->
                    case accepts(Db, Policy)
                         andalso lists:any(fun(T) -> in_scope(T, Name, Source, Db) end, Verified) of
                        false -> Base#{state => refused_by_policy};
                        true -> check_body(St, MBody, Base)
                    end
            end
    end.

check_body(#{action := withdraw}, _Body, Base) ->
    Base#{state => trusted};
check_body(St, Body, Base) ->
    case barrel_design_statement:check_manifest(St, Body) of
        {ok, Design} -> Base#{state => trusted, design => Design};
        {error, malformed} -> Base#{state => malformed}
    end.

keys(KeyId, #{trust := Trust, self := Self}) ->
    [T || #{key_id := K} = T <- Self ++ Trust, K =:= KeyId].

accepts(_Db, #{accept_dbs := all}) -> true;
accepts(Db, #{accept_dbs := Dbs}) -> lists:member(Db, Dbs).

%% the node's own key signs only for the database it runs in
in_scope(#{self := true}, _Name, Source, Db) -> Source =:= Db;
in_scope(#{names := Names, dbs := Dbs}, Name, Source, _Db) ->
    member(Name, Names) andalso member(Source, Dbs).

member(_X, all) -> true;
member(X, L) when is_list(L) -> lists:member(X, L);
member(_X, _) -> false.

%% @doc The module bytes a publication's attachments carry: all present
%% and matching their names, or what is wrong.
-spec module_bytes(binary(), entry()) ->
    {ok, #{binary() => binary()}} | waiting_for_modules | digest_mismatch.
module_bytes(Db, #{id := Id, statement := #{modules := Mods}}) ->
    lists:foldl(fun(D, {ok, Acc}) ->
                        case barrel_docdb:get_attachment(Db, Id,
                                                          barrel_design_statement:attachment_name(D)) of
                            {ok, Bytes} ->
                                case crypto:hash(sha256, Bytes) of
                                    D -> {ok, Acc#{D => Bytes}};
                                    _ -> digest_mismatch
                                end;
                            {error, _} -> waiting_for_modules
                        end;
                   (_, Other) -> Other
                end, {ok, #{}}, Mods).

%%====================================================================
%% Decision
%%====================================================================

%% @doc What a name should follow, from its catalog record and its
%% trusted statements: `keep', `{activate, Entry}', `{withdraw, Entry}',
%% `{conflict, Version}' or `refuse' (an active publication whose
%% provenance the policy no longer accepts).
-spec decide(map(), [entry()], boolean()) -> term().
decide(Record, Trusted, ProvenanceTrusted) ->
    Mark = maps:get(mark, Record, none),
    Ranked = [{rank(St), E} || #{statement := St} = E <- Trusted],
    Top = lists:max([mark_rank(Mark) | [R || {R, _} <- Ranked]]),
    AtTop = [E || {R, E} <- Ranked, R =:= Top],
    case Top of
        none ->
            keep;
        {N, 0} ->
            Digests = lists:usort([D || #{statement := #{manifest := D}} <- AtTop]
                                  ++ [D || #{version := V, action := publish, manifest := D} <- [Mark],
                                           V =:= N]),
            case {Digests, mark_rank(Mark) =:= Top} of
                {[_, _ | _], _} -> {conflict, N};
                {[_], true} -> follow_mark(Record, AtTop, ProvenanceTrusted);
                {[_], false} -> {activate, first(AtTop)}
            end;
        {_N, 1} ->
            keep;
        {_N, 2} when AtTop =:= [] -> keep;
        {_N, 2} ->
            case mark_rank(Mark) =:= Top of
                true -> keep;
                false -> {withdraw, first(AtTop)}
            end
    end.

%% The mark is the top: an active design stays unless its provenance is
%% no longer trusted; one refused before comes back once it is.
follow_mark(#{status := active}, _AtTop, false) -> refuse;
follow_mark(#{status := refused_by_policy}, [_ | _] = AtTop, true) -> {activate, first(AtTop)};
follow_mark(_Record, _AtTop, _Trusted) -> keep.

rank(#{version := V, action := publish}) -> {V, 0};
rank(#{version := V, action := withdraw}) -> {V, 2}.

mark_rank(none) -> none;
mark_rank(#{version := V, action := publish}) -> {V, 0};
mark_rank(#{version := V, action := conflict}) -> {V, 1};
mark_rank(#{version := V, action := withdraw}) -> {V, 2}.

%% one statement for one meaning: the lowest id
first(Entries) ->
    hd(lists:sort(fun(#{id := A}, #{id := B}) -> A =< B end, Entries)).
