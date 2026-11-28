%% @doc Installed designs and their module bytes, kept as local documents
%% of the source database: persisted and backed up with it, never
%% replicated, and never part of its changes feed, so no map sees them.
-module(barrel_design_catalog).

-export([designs/1, design/2, put_design/2, delete_design/2,
         module_bytes/2, put_module/3, delete_module/2, modules/1]).
-export([has_designs/1, has_statements/1]).

-define(DESIGN, <<"barrel_design/design/">>).
-define(MODULES, <<"barrel_design/module/">>).

-define(STATEMENTS, <<"barrel_design:">>).

%% @doc Whether the database has a catalog entry or a publication
%% record: the two things that make barrel_design follow it.
-spec has_designs(binary()) -> boolean().
has_designs(Db) ->
    try barrel_docdb:fold_local_docs(Db, ?DESIGN, fun(_, _, _) -> true end, false) of
        {ok, Found} -> Found orelse has_statements(Db)
    catch
        _:_ -> false
    end.

%% @doc Whether any publication record exists, deleted winners included:
%% a live signed version can sit behind a deleted one.
-spec has_statements(binary()) -> boolean().
has_statements(Db) ->
    try barrel_docdb:fold_docs(Db, fun(_, _) -> {stop, true} end, false,
                               #{id_prefix => ?STATEMENTS, include_deleted => true}) of
        {ok, Found} -> Found
    catch
        _:_ -> false
    end.

-spec designs(binary()) -> {ok, #{binary() => map()}} | {error, term()}.
designs(Db) ->
    case barrel_docdb:fold_local_docs(Db, ?DESIGN,
            fun(_Id, #{<<"design">> := D = #{name := Name}}, Acc) -> Acc#{Name => current(D)};
               (_Id, _Other, Acc) -> Acc
            end, #{}) of
        {ok, Designs} -> {ok, Designs};
        {error, _} = Error -> Error
    end.

-spec design(binary(), binary()) -> {ok, map()} | {error, not_found}.
design(Db, Name) ->
    case barrel_docdb:get_local_doc(Db, <<?DESIGN/binary, Name/binary>>) of
        {ok, #{<<"design">> := D}} -> {ok, current(D)};
        _ -> {error, not_found}
    end.

%% A design stored by an earlier release, normalized again: new keys get
%% their defaults, so it compares equal to its own manifest submitted
%% today. Normalization is idempotent; a design it refuses is kept as
%% stored.
current(Stored) ->
    case barrel_design_manifest:normalize(Stored) of
        {ok, D} -> D;
        {error, Why} ->
            logger:warning("barrel_design: stored design ~s kept as is: ~p",
                           [maps:get(name, Stored, <<"?">>), Why]),
            Stored
    end.

-spec put_design(binary(), map()) -> ok | {error, term()}.
put_design(Db, #{name := Name} = Design) ->
    barrel_docdb:put_local_doc(Db, <<?DESIGN/binary, Name/binary>>, #{<<"design">> => Design}).

-spec delete_design(binary(), binary()) -> ok | {error, term()}.
delete_design(Db, Name) ->
    case barrel_docdb:delete_local_doc(Db, <<?DESIGN/binary, Name/binary>>) of
        {error, not_found} -> ok;
        Other -> Other
    end.

-spec module_bytes(binary(), binary()) -> {ok, binary()} | {error, not_found}.
module_bytes(Db, Digest) ->
    case barrel_docdb:get_local_doc(Db, module_id(Digest)) of
        {ok, #{<<"bytes">> := Bytes}} -> {ok, Bytes};
        _ -> {error, not_found}
    end.

-spec put_module(binary(), binary(), binary()) -> ok | {error, term()}.
put_module(Db, Digest, Bytes) ->
    barrel_docdb:put_local_doc(Db, module_id(Digest), #{<<"bytes">> => Bytes}).

-spec delete_module(binary(), binary()) -> ok | {error, term()}.
delete_module(Db, Digest) ->
    case barrel_docdb:delete_local_doc(Db, module_id(Digest)) of
        {error, not_found} -> ok;
        Other -> Other
    end.

-spec modules(binary()) -> {ok, [binary()]} | {error, term()}.
modules(Db) ->
    Len = byte_size(?MODULES),
    barrel_docdb:fold_local_docs(Db, ?MODULES,
        fun(<<_:Len/binary, Hex/binary>>, _Doc, Acc) -> [binary:decode_hex(Hex) | Acc] end, []).

module_id(Digest) ->
    <<?MODULES/binary, (binary:encode_hex(Digest, lowercase))/binary>>.
