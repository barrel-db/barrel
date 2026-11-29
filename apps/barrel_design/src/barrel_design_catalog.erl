%% @doc Installed designs and their module bytes, kept as local documents
%% of the source database: persisted and backed up with it, never
%% replicated, and never part of its changes feed, so no map sees them.
-module(barrel_design_catalog).

-export([designs/1, design/2, put_design/2, delete_design/2,
         module_bytes/2, put_module/3, delete_module/2, modules/1]).
-export([has_designs/1, has_statements/1]).
-export([record/2, records/1, put_record/3]).

-define(DESIGN, <<"barrel_design/design/">>).
-define(MODULES, <<"barrel_design/module/">>).

-define(STATEMENTS, <<"barrel_design:">>).

%% @doc Whether the database has a catalog entry or a publication
%% record: the two things that make barrel_design follow it.
-spec has_designs(binary()) -> boolean().
has_designs(Db) ->
    try barrel_docdb:fold_local_docs(Db, ?DESIGN,
                                     fun(_, #{<<"design">> := none}, Acc) -> Acc;
                                        (_, _, _) -> true end, false) of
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

%% @doc The designs a database runs: every name whose record holds one.
-spec designs(binary()) -> {ok, #{binary() => map()}} | {error, term()}.
designs(Db) ->
    case records(Db) of
        {ok, Records} ->
            {ok, maps:from_list([{N, D} || {N, #{design := D}} <- maps:to_list(Records),
                                           D =/= none])};
        {error, _} = Error ->
            Error
    end.

-spec design(binary(), binary()) -> {ok, map()} | {error, not_found}.
design(Db, Name) ->
    case record(Db, Name) of
        {ok, #{design := D}} when D =/= none -> {ok, D};
        _ -> {error, not_found}
    end.

%% @doc One name's record: its `design' (or `none'), `origin' (`local'
%% or `published'), the accepted `mark' (`#{version, action, manifest}'
%% or `none'), the `provenance' of a published one (`#{statement_id,
%% payload_digest, key_id, source_db, name}' or `none') and its `status'.
%% The document is never deleted, so a mark outlives an uninstall or a
%% withdrawal. A record written before marks existed is a local install.
-spec record(binary(), binary()) -> {ok, map()} | not_found.
record(Db, Name) ->
    case barrel_docdb:get_local_doc(Db, <<?DESIGN/binary, Name/binary>>) of
        {ok, Doc} -> {ok, from_doc(Doc)};
        _ -> not_found
    end.

-spec records(binary()) -> {ok, #{binary() => map()}} | {error, term()}.
records(Db) ->
    Len = byte_size(?DESIGN),
    barrel_docdb:fold_local_docs(Db, ?DESIGN,
        fun(<<_:Len/binary, Name/binary>>, Doc, Acc) -> Acc#{Name => from_doc(Doc)};
           (_Id, _Doc, Acc) -> Acc
        end, #{}).

from_doc(#{<<"design">> := D} = Doc) ->
    #{design => case D of none -> none; _ -> current(D) end,
      origin => maps:get(<<"origin">>, Doc, local),
      mark => maps:get(<<"mark">>, Doc, none),
      provenance => maps:get(<<"provenance">>, Doc, none),
      status => maps:get(<<"status">>, Doc, case D of none -> none; _ -> active end)}.

%% @doc Write a name's record durably: it is the commit point of an
%% install, an acceptance or a withdrawal.
-spec put_record(binary(), binary(), map()) -> ok | {error, term()}.
put_record(Db, Name, #{design := D, origin := O, mark := M, provenance := P, status := St}) ->
    barrel_docdb:put_local_doc(Db, <<?DESIGN/binary, Name/binary>>,
                               #{<<"design">> => D, <<"origin">> => O, <<"mark">> => M,
                                 <<"provenance">> => P, <<"status">> => St},
                               #{sync => true}).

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

%% @doc A local install: the record keeps its mark and provenance.
-spec put_design(binary(), map()) -> ok | {error, term()}.
put_design(Db, #{name := Name} = Design) ->
    Base = case record(Db, Name) of
        {ok, R} -> R;
        not_found -> #{mark => none, provenance => none}
    end,
    put_record(Db, Name, Base#{design => Design, origin => local, status => active}).

%% @doc A local uninstall: no design, the mark stays.
-spec delete_design(binary(), binary()) -> ok | {error, term()}.
delete_design(Db, Name) ->
    case record(Db, Name) of
        {ok, R} -> put_record(Db, Name, R#{design => none, status => none});
        not_found -> ok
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
