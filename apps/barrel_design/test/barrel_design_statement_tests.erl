%% The shared statement vector (vectors/statement_v1.json): its payloads,
%% digests, signatures, ids and manifest digest are rebuilt from its
%% documents and key, so another implementation can check itself
%% against the same file.
-module(barrel_design_statement_tests).
-include_lib("eunit/include/eunit.hrl").

vector() ->
    Here = filename:dirname(code:which(?MODULE)),
    [Path | _] = [P || D <- [filename:join(Here, "vectors"),
                             filename:join([Here, "..", "..", "..", "..", "apps", "barrel_design",
                                            "test", "vectors"])],
                       P <- [filename:join(D, "statement_v1.json")], filelib:is_file(P)],
    {ok, Bin} = file:read_file(Path),
    json:decode(Bin).

vector_test_() ->
    #{<<"key">> := #{<<"private_key">> := PrivHex, <<"public_key">> := PubHex}} = V = vector(),
    Priv = binary:decode_hex(PrivHex),
    Pub = binary:decode_hex(PubHex),
    [{atom_to_list(A), fun() -> check(maps:get(atom_to_binary(A), V), Priv, Pub) end}
     || A <- [publish, withdraw]]
        ++ [{"public key", fun() -> ?assertEqual(Pub, barrel_design_statement:public_key(Priv)) end},
            {"manifest", fun() -> manifest(maps:get(<<"publish">>, V)) end}].

check(#{<<"document">> := Doc, <<"payload">> := PHex, <<"payload_sha256">> := DHex,
        <<"signature">> := SHex, <<"id">> := Id}, Priv, Pub) ->
    {ok, #{statement := St, payload := Payload, signature := Sig}} =
        barrel_design_statement:parse(Doc),
    ?assertEqual(binary:decode_hex(PHex), Payload),
    ?assertEqual(binary:decode_hex(DHex), barrel_design_statement:digest(Payload)),
    ?assertEqual(binary:decode_hex(SHex), Sig),
    ?assertEqual(Sig, barrel_design_statement:sign(Payload, Priv)),
    ?assert(barrel_design_statement:verify(Payload, Sig, Pub)),
    ?assertEqual(Id, barrel_design_statement:doc_id(St)),
    ?assertEqual(Id, maps:get(<<"id">>, Doc)).

manifest(#{<<"document">> := #{<<"manifest_body">> := Body} = Doc,
           <<"manifest_sha256">> := MHex}) ->
    {ok, #{statement := St}} = barrel_design_statement:parse(Doc),
    {ok, Design} = barrel_design_statement:check_manifest(St, Body),
    ?assertEqual(binary:decode_hex(MHex), barrel_design_statement:manifest_digest(Design)).

%% Any change to a signed field or the id breaks the agreement checks.
tamper_test() ->
    #{<<"publish">> := #{<<"document">> := Doc}} = vector(),
    {ok, _} = barrel_design_statement:parse(Doc),
    [?assertEqual({error, malformed}, barrel_design_statement:parse(Doc#{K => V}))
     || {K, V} <- [{<<"version">>, 3}, {<<"name">>, <<"other">>}, {<<"db">>, <<"x">>},
                   {<<"key_id">>, <<"k">>}, {<<"action">>, <<"withdraw">>},
                   {<<"id">>, <<"barrel_design:receivables:2:publish:00">>},
                   {<<"version">>, 9223372036854775808}]],
    #{<<"manifest_body">> := Body} = Doc,
    {ok, #{statement := St}} = barrel_design_statement:parse(Doc),
    ?assertEqual({error, malformed},
                 barrel_design_statement:check_manifest(St, Body#{<<"version">> => 3})).
