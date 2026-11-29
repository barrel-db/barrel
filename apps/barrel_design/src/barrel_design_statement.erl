%% @doc Signed publication statements: the exact wire form.
%%
%% A statement says that design `name' at `version' is published (with
%% this manifest and these modules) or withdrawn, for source database
%% `db', signed by key `key_id'. Its signed payload is a CBOR map in
%% deterministic encoding (RFC 8949 section 4.2.1: definite lengths,
%% shortest integer forms, keys sorted by their encoded bytes) with text
%% keys:
%% <ul>
%% <li>`ctx': the text `barrel_design/statement/v1';</li>
%% <li>`action': `publish' or `withdraw';</li>
%% <li>`name': text, the manifest name rule (never contains `:');</li>
%% <li>`version': unsigned, 1 to 2^63 - 1;</li>
%% <li>`db': text, the publishing database;</li>
%% <li>`manifest': 32-byte byte string, SHA-256 of the manifest digest
%%     form, or null for a withdrawal;</li>
%% <li>`modules': array of 32-byte byte strings sorted bytewise, without
%%     duplicates; empty for a withdrawal;</li>
%% <li>`key_id': text.</li>
%% </ul>
%% The manifest digest form is the normalized manifest's canonical form
%% (barrel_design_manifest:canonical/1: atoms, tuples and binaries
%% tagged as text) in the same encoding. The signature is Ed25519 (RFC
%% 8032, pure) over the payload, so the same payload always signs to the
%% same bytes.
%%
%% The document id is `barrel_design:<name>:<version>:<action>:<hex
%% SHA-256 of the payload>' (decimal version, lowercase hex): each signed
%% statement has its own document. The body holds the payload fields as
%% JSON values (digests as lowercase hex), `manifest_body' (the
%% manifest's JSON form) for a publication, and `signature' (lowercase
%% hex); module bytes are attachments named `sha256-<hex>'.
-module(barrel_design_statement).

-export([payload/1, digest/1, sign/2, verify/3, doc_id/1, document/3, parse/1,
         check_manifest/2, manifest_digest/1, attachment_name/1, public_key/1,
         max_version/0]).

-define(CTX, <<"barrel_design/statement/v1">>).
-define(PREFIX, "barrel_design:").
-define(MAX_VERSION, 9223372036854775807).

-type statement() :: #{action := publish | withdraw, name := binary(),
                       version := pos_integer(), db := binary(),
                       manifest := binary() | null, modules := [binary()],
                       key_id := binary()}.
-export_type([statement/0]).

-spec max_version() -> pos_integer().
max_version() -> ?MAX_VERSION.

%% @doc The signed bytes of a statement.
-spec payload(statement()) -> binary().
payload(#{action := Action, name := Name, version := Version, db := Db,
          manifest := Manifest, modules := Modules, key_id := KeyId}) ->
    barrel_design_dcbor:encode(#{
        <<"ctx">> => ?CTX,
        <<"action">> => atom_to_binary(Action),
        <<"name">> => Name,
        <<"version">> => Version,
        <<"db">> => Db,
        <<"manifest">> => case Manifest of null -> null; D -> {bytes, D} end,
        <<"modules">> => [{bytes, M} || M <- lists:usort(Modules)],
        <<"key_id">> => KeyId}).

-spec digest(binary()) -> binary().
digest(Payload) -> crypto:hash(sha256, Payload).

-spec sign(binary(), binary()) -> binary().
sign(Payload, PrivateKey) ->
    crypto:sign(eddsa, none, Payload, [PrivateKey, ed25519]).

-spec verify(binary(), binary(), binary()) -> boolean().
verify(Payload, Signature, PublicKey) ->
    try crypto:verify(eddsa, none, Payload, Signature, [PublicKey, ed25519])
    catch _:_ -> false
    end.

%% @doc The public key of an Ed25519 private key (its 32-byte seed).
-spec public_key(binary()) -> binary().
public_key(PrivateKey) ->
    {Pub, _} = crypto:generate_key(eddsa, ed25519, PrivateKey),
    Pub.

-spec doc_id(statement()) -> binary().
doc_id(#{name := Name, version := Version, action := Action} = St) ->
    iolist_to_binary([?PREFIX, Name, $:, integer_to_binary(Version), $:, atom_to_binary(Action),
                      $:, hex(digest(payload(St)))]).

-spec attachment_name(binary()) -> binary().
attachment_name(Digest) -> <<"sha256-", (hex(Digest))/binary>>.

%% @doc The SHA-256 of a normalized manifest's digest form.
-spec manifest_digest(map()) -> binary().
manifest_digest(Design) ->
    crypto:hash(sha256, barrel_design_dcbor:encode(barrel_design_manifest:canonical(Design))).

%% @doc The statement document: payload fields, the signature and, for
%% a publication, the manifest's JSON form.
-spec document(statement(), binary(), map() | none) -> map().
document(#{action := Action, name := Name, version := Version, db := Db, manifest := M,
           modules := Mods, key_id := KeyId} = St, Signature, ManifestBody) ->
    Base = #{<<"id">> => doc_id(St),
             <<"type">> => <<"barrel_design_statement">>,
             <<"format">> => 1,
             <<"action">> => atom_to_binary(Action),
             <<"name">> => Name,
             <<"version">> => Version,
             <<"db">> => Db,
             <<"manifest">> => case M of null -> null; _ -> hex(M) end,
             <<"modules">> => [hex(D) || D <- lists:usort(Mods)],
             <<"key_id">> => KeyId,
             <<"signature">> => hex(Signature)},
    case ManifestBody of
        none -> Base;
        Body -> Base#{<<"manifest_body">> => Body}
    end.

%% @doc A statement document, checked on its own: its fields are well
%% formed and rebuild a payload whose digest and fields are the ones its
%% id names. The signature and the manifest are checked by the caller,
%% which knows the keys (verify/3, check_manifest/2).
-spec parse(map()) -> {ok, #{statement := statement(), payload := binary(),
                              signature := binary(), manifest_body := map() | none}}
                    | {error, malformed}.
parse(#{<<"id">> := Id, <<"type">> := <<"barrel_design_statement">>, <<"format">> := 1,
        <<"action">> := ActionBin, <<"name">> := Name, <<"version">> := Version,
        <<"db">> := Db, <<"manifest">> := MHex, <<"modules">> := ModHex,
        <<"key_id">> := KeyId, <<"signature">> := SigHex} = Doc)
  when is_binary(Name), is_integer(Version), Version >= 1, Version =< ?MAX_VERSION,
       is_binary(Db), is_list(ModHex), is_binary(KeyId), is_binary(SigHex) ->
    try
        Action = case ActionBin of
            <<"publish">> -> publish;
            <<"withdraw">> -> withdraw
        end,
        Manifest = case MHex of
            null -> null;
            _ -> digest_bytes(MHex)
        end,
        Modules = [digest_bytes(H) || H <- ModHex],
        Modules =:= lists:usort(Modules) orelse throw(malformed),
        Body = maps:get(<<"manifest_body">>, Doc, none),
        case Action of
            publish -> (Manifest =/= null andalso is_map(Body)) orelse throw(malformed);
            withdraw -> (Manifest =:= null andalso Modules =:= [] andalso Body =:= none)
                            orelse throw(malformed)
        end,
        (byte_size(SigHex) =:= 128 andalso SigHex =:= string:lowercase(SigHex))
            orelse throw(malformed),
        Signature = binary:decode_hex(SigHex),
        St = #{action => Action, name => Name, version => Version, db => Db,
               manifest => Manifest, modules => Modules, key_id => KeyId},
        %% the id names this exact payload
        Id =:= doc_id(St) orelse throw(malformed),
        {ok, #{statement => St, payload => payload(St), signature => Signature,
               manifest_body => Body}}
    catch
        _:_ -> {error, malformed}
    end;
parse(_) ->
    {error, malformed}.

%% @doc A publication's manifest agrees with its statement: it normalizes
%% to the statement's name and version, its digest form hashes to the
%% signed digest, and it runs exactly the signed modules.
-spec check_manifest(statement(), map()) -> {ok, map()} | {error, malformed}.
check_manifest(#{name := Name, version := Version, manifest := Digest, modules := Mods}, Body) ->
    case barrel_design_manifest:normalize(Body) of
        {ok, #{name := Name, version := Version} = Design} ->
            case manifest_digest(Design) =:= Digest
                 andalso barrel_design_manifest:modules(Design) =:= lists:usort(Mods) of
                true -> {ok, Design};
                false -> {error, malformed}
            end;
        _ ->
            {error, malformed}
    end.

digest_bytes(Hex) when is_binary(Hex), byte_size(Hex) =:= 64 ->
    Hex =:= string:lowercase(Hex) orelse throw(malformed),
    binary:decode_hex(Hex);
digest_bytes(_) ->
    throw(malformed).

hex(B) -> binary:encode_hex(B, lowercase).
