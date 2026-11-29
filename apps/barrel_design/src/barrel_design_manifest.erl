%% @doc Design manifests: validation, normalization and view signatures.
%%
%% A design is plain data: a name, a version and named views. A view
%% selects documents with a BQL predicate, builds rows with either a
%% native projection (key and value paths) or a Wasm map, and may total
%% them with `_sum', `_count' or a Wasm reducer run at read time
%% (`#{module, export, value}'). Keys of the input may be atoms or
%% binaries, so a manifest read from JSON normalizes the same way.
%%
%% The signature of a view hashes its selector, key and value specs,
%% reducer, map module digest, ABI, export, fields, the limits that
%% bound a map and the key encoding version. Titles, `build' and the
%% read-time limits do not count, so a caption edit keeps the index and
%% a view stored by an earlier release keeps its signature.
-module(barrel_design_manifest).

-export([normalize/1, signature/1, modules/1, view_modules/1, default_limits/0, canonical/1,
         to_json/1]).
-export([selector/1, selected/2]).

-define(NAME_MAX, 64).
-define(MAX_VIEWS, 32).
-define(MAX_KEY_PARTS, 8).
-define(MAX_FIELDS, 16).
-define(MAX_PATH, 16).

-define(LIMITS, [
    %% key, default, min, max
    {fuel, 50000, 1, 10000000},
    %% a backstop: fuel bounds the work, this bounds a stalled call
    {timeout_ms, 1000, 1, 5000},
    {max_memory_pages, 1, 1, 16},
    {max_depth, 64, 1, 1024},
    {max_heap_words, 262144, 16384, 8388608},
    {max_host_calls, 256, 1, 100000},
    {max_rows, 16, 1, 1024},
    {max_key_bytes, 512, 1, 1024},
    {max_value_bytes, 256, 1, 4096},
    {max_field_bytes, 4096, 1, 65536},
    %% read time: a Wasm reducer's batches, and one read's deadline
    {max_reduce_values, 64, 2, 1024},
    {max_reduce_bytes, 16384, 32, 65536},
    {read_timeout_ms, 5000, 1, 60000}
]).

%% The limits a view's rows depend on, hashed into its signature.
-define(MAP_LIMITS, [fuel, timeout_ms, max_memory_pages, max_depth, max_heap_words,
                     max_host_calls, max_rows, max_key_bytes, max_value_bytes,
                     max_field_bytes]).

-type design() :: #{name := binary(), version := pos_integer(),
                    views := #{binary() => view()}, title => binary()}.
-type view() :: map().
-export_type([design/0, view/0]).

%%====================================================================
%% Normalize
%%====================================================================

-spec normalize(map()) -> {ok, design()} | {error, term()}.
normalize(Design) when is_map(Design) ->
    try
        D = keys(Design, [name, version, views, title]),
        Name = name(get(name, D), design_name),
        Version = case get(version, D) of
            V when is_integer(V), V >= 1 -> V;
            V -> throw({invalid_version, V})
        end,
        Views0 = case get(views, D) of
            Vs when is_map(Vs), map_size(Vs) >= 1, map_size(Vs) =< ?MAX_VIEWS -> Vs;
            Vs -> throw({invalid_views, Vs})
        end,
        Views = maps:from_list(
            [begin
                 VName = name(K, view_name),
                 {VName, view(VName, Val)}
             end || {K, Val} <- maps:to_list(Views0)]),
        map_size(Views) =:= map_size(Views0) orelse throw(duplicate_view_name),
        Base = #{name => Name, version => Version, views => Views},
        {ok, case maps:find(title, D) of
                 {ok, T} -> Base#{title => text(T, title)};
                 error -> Base
             end}
    catch
        throw:Reason -> {error, Reason}
    end;
normalize(Other) ->
    {error, {invalid_design, Other}}.

view(Name, View) when is_map(View) ->
    V = keys(View, [select, key, value, reduce, map, limits, title, build]),
    Select = case get(select, V) of
        S when is_binary(S) -> S;
        S -> throw({invalid_select, Name, S})
    end,
    case selector(Select) of
        {ok, _} -> ok;
        {error, Why} -> throw({invalid_select, Name, Why})
    end,
    Map = map_spec(Name, maps:get(map, V, native)),
    Key = key_spec(Name, Map, get(key, V)),
    Value = value_spec(Name, Map, maps:get(value, V, undefined)),
    Reduce = reduce(Name, Map, maps:get(reduce, V, none)),
    check_reduce(Name, Reduce, Value),
    Limits = limits(Name, maps:get(limits, V, #{})),
    %% two partials always fit one rereduce call
    #{max_reduce_bytes := RB, max_value_bytes := VB} = Limits,
    RB >= 2 * VB + 16 orelse throw({invalid_limit, Name, max_reduce_bytes, RB}),
    Base = #{select => Select, map => Map, key => Key, value => Value,
             reduce => Reduce, limits => Limits, build => build(Name, maps:get(build, V, eager))},
    case maps:find(title, V) of
        {ok, T} -> Base#{title => text(T, {Name, title})};
        error -> Base
    end;
view(Name, View) ->
    throw({invalid_view, Name, View}).

map_spec(_Name, native) -> native;
map_spec(_Name, <<"native">>) -> native;
map_spec(Name, Map) when is_map(Map) ->
    M = keys(Map, [abi, module, export, fields]),
    case maps:get(abi, M, 1) of
        1 -> ok;
        Abi -> throw({unsupported_abi, Name, Abi})
    end,
    Digest = digest(Name, get(module, M)),
    Export = case maps:get(export, M, <<"map">>) of
        E when is_binary(E), byte_size(E) >= 1, byte_size(E) =< 64 -> E;
        E -> throw({invalid_export, Name, E})
    end,
    Fields = case maps:get(fields, M, []) of
        Fs when is_list(Fs), length(Fs) =< ?MAX_FIELDS -> [field(Name, F) || F <- Fs];
        Fs -> throw({invalid_fields, Name, Fs})
    end,
    #{abi => 1, module => Digest, export => Export, fields => Fields};
map_spec(Name, Other) ->
    throw({invalid_map, Name, Other}).

digest(_Name, <<D:32/binary>>) -> D;
digest(Name, Hex) when is_binary(Hex), byte_size(Hex) =:= 64 ->
    try binary:decode_hex(Hex)
    catch error:badarg -> throw({invalid_module_digest, Name})
    end;
digest(Name, _) ->
    throw({invalid_module_digest, Name}).

field(Name, {Path, Type}) ->
    field(Name, #{path => Path, type => Type});
field(Name, F) when is_map(F) ->
    M = keys(F, [path, type]),
    Path = path(Name, get(path, M)),
    Type = field_type(Name, get(type, M)),
    Path =/= [] orelse Type =:= any orelse throw({root_field_must_be_any, Name}),
    {Path, Type};
field(Name, F) ->
    throw({invalid_field, Name, F}).

%% A normalized key normalizes to itself.
key_spec(Name, Map, {array, Parts}) when is_list(Parts) -> key_spec(Name, Map, Parts);
key_spec(Name, Map, {scalar, Part}) when is_map(Part) -> key_spec(Name, Map, Part);
key_spec(Name, Map, Parts) when is_list(Parts), Parts =/= [],
                                length(Parts) =< ?MAX_KEY_PARTS ->
    Comps = [key_part(Name, Map, P) || P <- Parts],
    Cats = [C || #{category := C} <- Comps],
    %% categories are leading columns: true* false*
    {_, Rest} = lists:splitwith(fun(C) -> C end, Cats),
    lists:member(true, Rest) andalso throw({category_not_leading, Name}),
    {array, Comps};
key_spec(Name, Map, Part) when is_map(Part) ->
    Comp = key_part(Name, Map, Part),
    maps:get(category, Comp) andalso throw({category_needs_array_key, Name}),
    {scalar, Comp};
key_spec(Name, _Map, Other) ->
    throw({invalid_key, Name, Other}).

key_part(Name, Map, P) when is_map(P) ->
    M = keys(P, [type, category, path, title]),
    Type = key_type(Name, maps:get(type, M, any)),
    Category = case maps:get(category, M, false) of
        C when is_boolean(C) -> C;
        C -> throw({invalid_category, Name, C})
    end,
    Base = #{type => Type, category => Category},
    WithPath = case {Map, maps:find(path, M)} of
        {native, {ok, Path}} -> Base#{path => path(Name, Path)};
        {native, error} -> throw({native_key_needs_path, Name});
        {_, {ok, _}} -> throw({wasm_key_has_path, Name});
        {_, error} -> Base
    end,
    case maps:find(title, M) of
        {ok, T} -> WithPath#{title => text(T, {Name, title})};
        error -> WithPath
    end;
key_part(Name, _Map, P) ->
    throw({invalid_key_part, Name, P}).

value_spec(_Name, _Map, undefined) -> #{type => any};
value_spec(Name, native, V) when is_map(V) ->
    M = keys(V, [path, sum, type, title]),
    case {maps:find(sum, M), maps:find(path, M)} of
        {{ok, P}, error} -> #{sum => path(Name, P), type => i64};
        {error, {ok, P}} -> #{path => path(Name, P), type => value_type(Name, maps:get(type, M, any))};
        _ -> throw({invalid_value, Name, V})
    end;
value_spec(Name, _Wasm, V) when is_map(V) ->
    M = keys(V, [type, title]),
    #{type => value_type(Name, maps:get(type, M, any))};
value_spec(Name, _Map, V) ->
    throw({invalid_value, Name, V}).

%% When a view's index is first built: at install (`eager') or on its
%% first query, refresh or wait (`on_first_read'). Not part of the
%% signature: it never changes the rows.
build(_Name, B) when B =:= eager; B =:= <<"eager">> -> eager;
build(_Name, B) when B =:= on_first_read; B =:= <<"on_first_read">> -> on_first_read;
build(Name, B) -> throw({invalid_build, Name, B}).

reduce(_Name, _Map, R) when R =:= none; R =:= <<"none">> -> none;
reduce(_Name, _Map, R) when R =:= '_sum'; R =:= <<"_sum">> -> '_sum';
reduce(_Name, _Map, R) when R =:= '_count'; R =:= <<"_count">> -> '_count';
reduce(Name, Map, R) when is_map(R) ->
    %% a Wasm reducer: by default the map's own module
    M = keys(R, [module, export, value]),
    Digest = case {maps:find(module, M), Map} of
        {{ok, D}, _} -> digest(Name, D);
        {error, #{module := D}} -> D;
        {error, native} -> throw({reducer_needs_module, Name})
    end,
    Export = case maps:get(export, M, <<"reduce">>) of
        E when is_binary(E), byte_size(E) >= 1, byte_size(E) =< 64 -> E;
        E -> throw({invalid_export, Name, E})
    end,
    Value = case maps:get(value, M, #{type => any}) of
        V when is_map(V) -> #{type => value_type(Name, maps:get(type, keys(V, [type, title]), any))};
        V -> throw({invalid_value, Name, V})
    end,
    #{module => Digest, export => Export, value => Value};
reduce(Name, _Map, R) -> throw({invalid_reduce, Name, R}).

check_reduce(Name, '_sum', #{type := T}) when T =/= i64 ->
    throw({sum_needs_i64_value, Name});
check_reduce(_Name, _Reduce, _Value) ->
    ok.

limits(Name, L) when is_map(L) ->
    Given = keys(L, [K || {K, _, _, _} <- ?LIMITS]),
    maps:from_list(
        [case maps:find(K, Given) of
             {ok, V} when is_integer(V), V >= Min, V =< Max -> {K, V};
             {ok, V} -> throw({invalid_limit, Name, K, V});
             error -> {K, Def}
         end || {K, Def, Min, Max} <- ?LIMITS]);
limits(Name, L) ->
    throw({invalid_limits, Name, L}).

-spec default_limits() -> map().
default_limits() ->
    maps:from_list([{K, Def} || {K, Def, _, _} <- ?LIMITS]).

%%====================================================================
%% Signatures and module references
%%====================================================================

%% @doc SHA-256 of the canonical semantic form of a normalized view.
-spec signature(view()) -> binary().
signature(View) ->
    Semantic = #{select => maps:get(select, View),
                 map => maps:get(map, View),
                 key => untitled(maps:get(key, View)),
                 value => maps:remove(title, maps:get(value, View)),
                 reduce => maps:get(reduce, View),
                 limits => maps:with(?MAP_LIMITS, maps:get(limits, View)),
                 key_encoding => barrel_design_key:version()},
    crypto:hash(sha256, barrel_docdb_codec_cbor:encode_cbor(canonical(Semantic))).

untitled({array, Comps}) -> {array, [maps:remove(title, C) || C <- Comps]};
untitled({scalar, Comp}) -> {scalar, maps:remove(title, Comp)}.

%% @doc A normalized design as JSON values: binary keys, texts, numbers,
%% lists; digests as lowercase hex. normalize/1 gives the design back.
-spec to_json(design()) -> map().
to_json(#{name := Name, version := Version, views := Views} = D) ->
    Base = #{<<"name">> => Name, <<"version">> => Version,
             <<"views">> => maps:map(fun(_, V) -> view_json(V) end, Views)},
    case D of
        #{title := T} -> Base#{<<"title">> => T};
        _ -> Base
    end.

view_json(#{select := Sel, map := Map, key := Key, value := Value, reduce := Reduce,
            limits := Limits, build := Build} = V) ->
    Base = #{<<"select">> => Sel, <<"map">> => map_json(Map), <<"key">> => key_json(Key),
             <<"value">> => value_json(Value), <<"reduce">> => reduce_json(Reduce),
             <<"limits">> => maps:fold(fun(K, X, Acc) -> Acc#{atom_to_binary(K) => X} end,
                                       #{}, Limits),
             <<"build">> => atom_to_binary(Build)},
    case V of
        #{title := T} -> Base#{<<"title">> => T};
        _ -> Base
    end.

map_json(native) -> <<"native">>;
map_json(#{abi := Abi, module := D, export := E, fields := Fields}) ->
    #{<<"abi">> => Abi, <<"module">> => binary:encode_hex(D, lowercase), <<"export">> => E,
      <<"fields">> => [#{<<"path">> => P, <<"type">> => type_json(T)} || {P, T} <- Fields]}.

key_json({array, Comps}) -> [comp_json(C) || C <- Comps];
key_json({scalar, Comp}) -> comp_json(Comp).

comp_json(C) ->
    maps:fold(fun(type, T, Acc) -> Acc#{<<"type">> => type_json(T)};
                 (category, B, Acc) -> Acc#{<<"category">> => B};
                 (path, P, Acc) -> Acc#{<<"path">> => P};
                 (title, T, Acc) -> Acc#{<<"title">> => T}
              end, #{}, C).

value_json(#{sum := P}) -> #{<<"sum">> => P};
value_json(#{path := P, type := T}) -> #{<<"path">> => P, <<"type">> => type_json(T)};
value_json(#{type := T}) -> #{<<"type">> => type_json(T)}.

reduce_json(none) -> <<"none">>;
reduce_json(R) when is_atom(R) -> atom_to_binary(R);
reduce_json(#{module := D, export := E, value := #{type := T}}) ->
    #{<<"module">> => binary:encode_hex(D, lowercase), <<"export">> => E,
      <<"value">> => #{<<"type">> => type_json(T)}}.

type_json({array, E}) -> <<"array:", (atom_to_binary(E))/binary>>;
type_json(T) -> atom_to_binary(T).

%% atoms and tuples become tagged binaries and lists
-spec canonical(term()) -> term().
canonical(M) when is_map(M) ->
    maps:from_list([{canonical_key(K), canonical(V)} || {K, V} <- maps:to_list(M)]);
canonical(L) when is_list(L) -> [canonical(E) || E <- L];
canonical(T) when is_tuple(T) -> [<<"t">> | [canonical(E) || E <- tuple_to_list(T)]];
canonical(A) when is_atom(A) -> <<"a:", (atom_to_binary(A))/binary>>;
canonical(B) when is_binary(B) -> <<"b:", (binary:encode_hex(B))/binary>>;
canonical(I) when is_integer(I) -> I.

canonical_key(K) when is_atom(K) -> atom_to_binary(K);
canonical_key(K) when is_binary(K) -> K.

%% @doc Module digests the design's views reference.
-spec modules(design()) -> [binary()].
modules(#{views := Views}) ->
    lists:usort(lists:append([view_modules(V) || V <- maps:values(Views)])).

%% @doc The modules one view runs: its map's and its reducer's.
-spec view_modules(view()) -> [binary()].
view_modules(View) ->
    lists:usort([D || #{module := D} <- [maps:get(map, View), maps:get(reduce, View)]]).

%%====================================================================
%% Selectors
%%====================================================================

%% @doc Compile a stored selector: `SELECT * FROM db WHERE ...' over one
%% document, with no parameters, ordering, limits, projection or unnest.
-spec selector(binary()) -> {ok, map()} | {error, term()}.
selector(Bql) ->
    case barrel_bql:compile(Bql) of
        {ok, #{source := {collection, _}, subscribe := false, unnest := undefined,
               spec := Spec,
               post := #{order := undefined, offset := 0, limit := undefined,
                         project := star, doc_where := [], residual := Residual}}} ->
            Where = case maps:get(where, Spec, []) of
                [] -> none;
                Conds ->
                    {ok, Compiled} = barrel_query:compile(#{where => Conds}),
                    Compiled
            end,
            {ok, #{where => Where, residual => Residual,
                   id_prefix => maps:get(id_prefix, Spec, undefined),
                   id_range => maps:get(id_range, Spec, {undefined, undefined})}};
        {ok, _Other} ->
            {error, not_a_document_predicate};
        {error, Error} ->
            {error, barrel_bql:format_error(Error)}
    end.

%% @doc Whether a document (with its `id') passes a compiled selector.
-spec selected(map(), map()) -> boolean().
selected(#{where := Where, residual := Residual, id_prefix := Prefix,
           id_range := {Start, End}}, #{<<"id">> := Id} = Doc) ->
    id_ok(Id, Prefix, Start, End)
        andalso (Where =:= none orelse barrel_query:match(Where, Doc))
        andalso (Residual =:= []
                 orelse barrel_bql_exec:residual_match(
                          Residual, #{doc => Doc, elem => undefined, score => #{}})).

id_ok(Id, Prefix, _Start, _End) when is_binary(Prefix) ->
    Size = byte_size(Prefix),
    case Id of
        <<Prefix:Size/binary, _/binary>> -> true;
        _ -> false
    end;
id_ok(Id, undefined, Start, End) ->
    (Start =:= undefined orelse Id >= Start) andalso (End =:= undefined orelse Id < End).

%%====================================================================
%% Helpers
%%====================================================================

%% Known keys may be atoms or binaries; unknown keys are refused.
keys(Map, Known) ->
    maps:fold(
        fun(K, V, Acc) when is_atom(K) ->
                lists:member(K, Known) orelse throw({unknown_key, K}),
                Acc#{K => V};
           (K, V, Acc) when is_binary(K) ->
                case [A || A <- Known, atom_to_binary(A) =:= K] of
                    [A] -> Acc#{A => V};
                    [] -> throw({unknown_key, K})
                end;
           (K, _V, _Acc) ->
                throw({unknown_key, K})
        end, #{}, Map).

get(K, M) ->
    case maps:find(K, M) of
        {ok, V} -> V;
        error -> throw({missing, K})
    end.

name(N, What) when is_binary(N), byte_size(N) >= 1, byte_size(N) =< ?NAME_MAX ->
    case re:run(N, <<"^[a-z][a-z0-9_]*$">>, [{capture, none}]) of
        match -> N;
        nomatch -> throw({invalid_name, What, N})
    end;
name(N, What) ->
    throw({invalid_name, What, N}).

text(T, _What) when is_binary(T), byte_size(T) =< 256 -> T;
text(T, What) -> throw({invalid_text, What, T}).

path(Name, P) when is_list(P), length(P) =< ?MAX_PATH ->
    lists:foreach(fun(C) when is_binary(C), byte_size(C) >= 1 -> ok;
                     (C) when is_integer(C), C >= 0 -> ok;
                     (C) -> throw({invalid_path, Name, C})
                  end, P),
    P;
path(Name, P) ->
    throw({invalid_path, Name, P}).

key_type(Name, T) ->
    case type(T) of
        Ty when Ty =:= text; Ty =:= i64; Ty =:= bool; Ty =:= any -> Ty;
        _ -> throw({invalid_key_type, Name, T})
    end.

value_type(Name, T) ->
    case type(T) of
        Ty when Ty =:= text; Ty =:= i64; Ty =:= bool; Ty =:= any -> Ty;
        _ -> throw({invalid_value_type, Name, T})
    end.

field_type(Name, T) ->
    case type(T) of
        invalid -> throw({invalid_field_type, Name, T});
        Ty -> Ty
    end.

type(T) when T =:= text; T =:= i64; T =:= bool; T =:= any -> T;
type({array, E}) when E =:= text; E =:= i64 -> {array, E};
type(<<"text">>) -> text;
type(<<"i64">>) -> i64;
type(<<"bool">>) -> bool;
type(<<"any">>) -> any;
type(<<"array:text">>) -> {array, text};
type(<<"array:i64">>) -> {array, i64};
type(_) -> invalid.
