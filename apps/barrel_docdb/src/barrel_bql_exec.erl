%% @doc BQL post-stage executor for collection sources: drives
%% barrel_docdb:find/3 with a compiled plan and applies the per-row
%% stages (unnest expansion, frame-residual predicates, order,
%% offset/limit, projection).
%%
%% The frame helpers (frames_for/2, residual_match/2, finalize/3) are
%% also the reuse surface for the barrel module, which feeds them
%% table-function hits instead of find rows.
%%
%% A frame is #{doc := map() with id merged in, elem := term() |
%% undefined, score := map()}; score carries the synthetic _score /
%% _distance columns of table-function sources (empty here).
-module(barrel_bql_exec).

-export([
    run/3,
    fold/5,
    observe/2
]).

%% Frame surface reused by the barrel module for table functions.
-export([
    frames_for/2,
    residual_match/2,
    finalize/3
]).

-type frame() :: #{doc := map(), elem := term(), score := map()}.

%%====================================================================
%% Entry points (collection sources)
%%====================================================================

%% @doc Run a compiled plan. Streamable plans (no ORDER BY, no UNNEST)
%% keep find/3's chunk semantics: one chunk per call, meta carries the
%% continuation. Materializing plans paginate internally and return
%% everything.
-spec run(binary() | pid(), barrel_bql_lower:plan(), map()) ->
    {ok, [map()], map()} | {error, term()}.
run(Db, Plan, Opts) ->
    observe(Db, do_run(Db, Plan, Opts)).

do_run(_DbName, #{post := #{empty := true}}, _Opts) ->
    {ok, [], #{has_more => false, count => 0}};
do_run(Db, #{source := {source, _, _, _}} = Plan, Opts) ->
    run_source(Db, Plan, Opts);
do_run(DbName, #{streamable := true} = Plan, Opts) ->
    #{spec := Spec, post := #{project := Project}} = Plan,
    case barrel_docdb:find(DbName, Spec, find_opts(Opts)) of
        {ok, Rows, Meta} ->
            {ok, project_rows(Rows, Project), Meta};
        {error, _} = Error ->
            Error
    end;
do_run(DbName, Plan, Opts) ->
    case maps:is_key(continuation, Opts) of
        true ->
            {error, {unsupported, continuation}};
        false ->
            #{post := Post, unnest := Unnest} = Plan,
            case collect_frames(DbName, Plan, Opts) of
                {ok, Frames, LastSeq} ->
                    Rows = finalize(Frames, Post, Unnest),
                    {ok, Rows, #{has_more => false,
                                 count => length(Rows),
                                 last_seq => LastSeq}};
                {error, _} = Error ->
                    Error
            end
    end.

%% @doc Fold rows without materializing the full result (streamable
%% plans paginate internally; materializing plans fold the built list).
%% Fun(Row, Acc) -> {ok, Acc} | {stop, Acc} | {stop_before, Acc}: `stop'
%% consumes the row it was given, `stop_before' does not, so a source
%% read's continuation resumes after or at that row.
%%
%% A source read has one deadline for the whole call (`deadline',
%% `timeout_ms' or the source's default), checked before each row is
%% handed over; reaching it returns `{timeout, Acc, Meta}', with a
%% continuation when the plan streams.
-spec fold(binary() | pid(), barrel_bql_lower:plan(), map(),
           fun((map(), term()) -> {ok, term()} | {stop, term()} | {stop_before, term()}),
           term()) ->
    {ok, term(), map()} | {timeout, term(), map()} | {error, term()}.
fold(Db, Plan, Opts, Fun, Acc) ->
    observe(Db, do_fold(Db, Plan, Opts, Fun, Acc)).

do_fold(_DbName, #{post := #{empty := true}}, _Opts, _Fun, Acc) ->
    {ok, Acc, #{has_more => false, count => 0}};
do_fold(Db, #{source := {source, _, _, _}} = Plan, Opts, Fun, Acc) ->
    fold_source(Db, Plan, Opts, Fun, Acc);
do_fold(DbName, #{streamable := true} = Plan, Opts, Fun, Acc0) ->
    #{spec := Spec, post := #{project := Project}} = Plan,
    ChunkSize = maps:get(chunk_size, Opts, 100),
    fold_chunks(DbName, Spec, Project,
                maps:get(continuation, Opts, undefined),
                ChunkSize, Fun, Acc0);
do_fold(DbName, Plan, Opts, Fun, Acc0) ->
    case do_run(DbName, Plan, Opts) of
        {ok, Rows, Meta} ->
            {_, Acc} = fold_rows(Rows, Fun, Acc0),
            {ok, Acc, Meta};
        {error, _} = Error ->
            Error
    end.

%% @doc Add the observed version (`instance_id', `last_seq', read after
%% the run) to a successful result's meta.
-spec observe(binary() | pid(), {ok, term(), map()} | {timeout, term(), map()} | {error, term()}) ->
    {ok, term(), map()} | {timeout, term(), map()} | {error, term()}.
observe(Db, {ok, Result, Meta}) ->
    case barrel_docdb:db_observed_version(Db) of
        {ok, Observed} -> {ok, Result, maps:merge(Meta, Observed)};
        {error, _} -> {ok, Result, Meta}
    end;
observe(Db, {timeout, Result, Meta}) ->
    {ok, _, Meta1} = observe(Db, {ok, Result, Meta}),
    {timeout, Result, Meta1};
observe(_Db, {error, _} = Error) ->
    Error.

%%====================================================================
%% Frame surface (shared with barrel)
%%====================================================================

%% @doc Expand a document into frames: one per unnested array element,
%% or a single element-less frame. Missing / non-array unnest values
%% produce no frames (inner-join UNNEST).
-spec frames_for(map(), undefined | #{path := list(), alias := binary()}) ->
    [frame()].
frames_for(Doc, undefined) ->
    [#{doc => Doc, elem => undefined, score => #{}}];
frames_for(Doc, #{path := Path}) ->
    case get_path(Doc, Path) of
        {ok, Elements} when is_list(Elements) ->
            [#{doc => Doc, elem => Element, score => #{}}
             || Element <- Elements];
        _ ->
            []
    end.

%% @doc Evaluate the frame-residual conjuncts (tagged paths) against a
%% frame. Mirrors the engine's exists-and-satisfies leaf semantics.
-spec residual_match([term()], frame()) -> boolean().
residual_match(Conds, Frame) ->
    lists:all(fun(Cond) -> eval_cond(Cond, Frame) end, Conds).

%% @doc Order, offset/limit and project a list of frames.
-spec finalize([frame()], map(),
               undefined | #{path := list(), alias := binary()}) ->
    [map()].
finalize(Frames0, Post, Unnest) ->
    #{order := Order, offset := Offset, limit := Limit,
      project := Project} = Post,
    Frames1 = sort_frames(Frames0, Order),
    Frames2 = case Offset of
        0 -> Frames1;
        _ when Offset >= length(Frames1) -> [];
        _ -> lists:nthtail(Offset, Frames1)
    end,
    Frames = case Limit of
        undefined -> Frames2;
        _ -> lists:sublist(Frames2, Limit)
    end,
    [project_frame(Project, Frame, Unnest) || Frame <- Frames].

%%====================================================================
%% Find pagination
%%====================================================================

find_opts(Opts) ->
    maps:with([chunk_size, continuation], Opts).

collect_frames(DbName, Plan, Opts) ->
    #{spec := Spec, unnest := Unnest,
      post := #{residual := Residual, order := Order, offset := Offset,
                limit := Limit}} = Plan,
    ChunkSize = maps:get(chunk_size, Opts, 1000),
    %% Bounded queries without ORDER BY can stop scanning once enough
    %% surviving frames are collected; a sort needs everything.
    Need = case {Order, Limit} of
        {undefined, undefined} -> infinity;
        {undefined, _} -> Offset + Limit;
        {_, _} -> infinity
    end,
    collect_frames_loop(DbName, Spec, Unnest, Residual, ChunkSize,
                        Need, undefined, []).

collect_frames_loop(DbName, Spec, Unnest, Residual, ChunkSize, Need,
                    Cont, Acc) ->
    FindOpts = case Cont of
        undefined -> #{chunk_size => ChunkSize};
        _ -> #{chunk_size => ChunkSize, continuation => Cont}
    end,
    case barrel_docdb:find(DbName, Spec, FindOpts) of
        {ok, Rows, Meta} ->
            Frames = [Frame || Row <- Rows,
                               Frame <- row_frames(Row, Unnest),
                               residual_match(Residual, Frame)],
            Acc1 = Acc ++ Frames,
            Done = Need =/= infinity andalso length(Acc1) >= Need,
            case Meta of
                #{has_more := true, continuation := Cont1} when not Done ->
                    collect_frames_loop(DbName, Spec, Unnest, Residual,
                                        ChunkSize, Need, Cont1, Acc1);
                _ ->
                    {ok, Acc1, maps:get(last_seq, Meta, first)}
            end;
        {error, _} = Error ->
            Error
    end.

row_frames(#{<<"id">> := Id, <<"doc">> := Doc}, Unnest) ->
    frames_for(Doc#{<<"id">> => Id}, Unnest);
row_frames(_DeletedRow, _Unnest) ->
    [].

project_rows(Rows, Project) ->
    [project_frame(Project, Frame, undefined)
     || Row <- Rows, Frame <- row_frames(Row, undefined)].

fold_chunks(DbName, Spec, Project, Cont, ChunkSize, Fun, Acc0) ->
    FindOpts = case Cont of
        undefined -> #{chunk_size => ChunkSize};
        _ -> #{chunk_size => ChunkSize, continuation => Cont}
    end,
    case barrel_docdb:find(DbName, Spec, FindOpts) of
        {ok, Rows, Meta} ->
            ProjRows = project_rows(Rows, Project),
            case fold_rows(ProjRows, Fun, Acc0) of
                {stopped, Acc} ->
                    {ok, Acc, Meta};
                {ok, Acc} ->
                    case Meta of
                        #{has_more := true, continuation := Cont1} ->
                            fold_chunks(DbName, Spec, Project, Cont1,
                                        ChunkSize, Fun, Acc);
                        _ ->
                            {ok, Acc, Meta}
                    end
            end;
        {error, _} = Error ->
            Error
    end.

fold_rows([], _Fun, Acc) ->
    {ok, Acc};
fold_rows([Row | Rest], Fun, Acc0) ->
    case Fun(Row, Acc0) of
        {ok, Acc} -> fold_rows(Rest, Fun, Acc);
        {stop, Acc} -> {stopped, Acc};
        {stop_before, Acc} -> {stopped, Acc}
    end.

%%====================================================================
%% Registered sources (barrel_bql_source)
%%====================================================================

%% Pages pulled from a source while collecting, and the most rows a
%% plan may buffer when it has to sort them.
-define(SOURCE_PAGE, 1000).
-define(SOURCE_MAX_ROWS, 100000).

%% A plan whose order the source already produces streams: with no
%% LIMIT/OFFSET/UNNEST, run returns one chunk per call like find/3.
source_plan(#{source := {source, _Name, Module, Args}, unnest := Unnest,
              post := Post}) ->
    #{order := Order, offset := Offset, limit := Limit,
      doc_where := DocWhere} = Post,
    %% The source sees ORDER BY as a plain {FieldPath, Dir}.
    SourceOrder = case Order of
        {{b, Comps}, Dir} -> {Comps, Dir};
        _ -> Order
    end,
    Served = case SourceOrder of
        undefined -> true;
        {Path, _} when is_list(Path) ->
            _ = code:ensure_loaded(Module),
            erlang:function_exported(Module, ordered, 2)
                andalso Module:ordered(Args, SourceOrder);
        _ -> false
    end,
    Streams = Served andalso Limit =:= undefined andalso Offset =:= 0
              andalso Unnest =:= undefined,
    Match = case DocWhere of
        [] -> none;
        _ ->
            {ok, MatchPlan} = barrel_query:compile(#{where => DocWhere}),
            MatchPlan
    end,
    #{module => Module, args => Args, served => Served, streams => Streams,
      match => Match,
      query => #{where => DocWhere, order => SourceOrder, limit => Limit,
                 offset => Offset}}.

%% One page of a source. A source page may carry in its meta
%% `page_start', a continuation that replays this page under the same
%% snapshot, and `timeout => true' when the source stopped at the
%% request's deadline after the rows it returns.
source_page(Db, #{module := Module, args := Args, query := Query}, Cont,
            ChunkSize, Opts) ->
    Q0 = Query#{chunk_size => ChunkSize},
    Q = case Cont of
        undefined -> Q0;
        _ -> Q0#{continuation => Cont}
    end,
    case Module:run(Db, Args, Q, maps:without([params, continuation], Opts)) of
        {ok, Rows, Meta} when is_list(Rows), is_map(Meta) ->
            {ok, Rows, maps:get(continuation, Meta, undefined),
             maps:remove(continuation, Meta)};
        {error, _} = Error ->
            Error
    end.

source_frames(Rows, #{match := Match}, Unnest, Residual) ->
    [Frame || Row <- Rows, is_map(Row),
              Match =:= none orelse barrel_query:match(Match, Row),
              Frame <- frames_for(Row, Unnest),
              residual_match(Residual, Frame)].

%% The request's deadline, fixed once per call from `deadline'
%% (monotonic milliseconds), `timeout_ms' or the source's own default,
%% and passed unchanged to every page: later pages never restart the
%% clock. A continuation carries no deadline, so a call resuming one
%% has a budget of its own.
with_deadline(Db, #{module := Module, args := Args}, Opts) ->
    Deadline = case Opts of
        #{deadline := D} -> D;
        #{timeout_ms := T} when is_integer(T), T >= 0 -> now_ms() + T;
        _ ->
            _ = code:ensure_loaded(Module),
            case erlang:function_exported(Module, default_timeout, 2) of
                true ->
                    case Module:default_timeout(Db, Args) of
                        T when is_integer(T), T >= 0 -> now_ms() + T;
                        _ -> infinity
                    end;
                false -> infinity
            end
    end,
    (maps:remove(timeout_ms, Opts))#{deadline => Deadline}.

now_ms() -> erlang:monotonic_time(millisecond).

past(infinity) -> false;
past(Deadline) -> now_ms() >= Deadline.

%% Continuations of source plans: the next source page, or a position
%% inside a page (its replayable start and the rows already delivered
%% from it), as deterministic CBOR.
encode_cont({next, C}) -> barrel_docdb_codec_cbor:encode_wire(#{<<"c">> => C});
encode_cont({page, Start, N}) ->
    barrel_docdb_codec_cbor:encode_wire(#{<<"p">> => Start, <<"n">> => N}).

decode_cont(undefined) -> {ok, {next, undefined}};
decode_cont(Bin) when is_binary(Bin) ->
    try barrel_docdb_codec_cbor:decode_cbor(Bin) of
        #{<<"c">> := C} -> {ok, {next, C}};
        #{<<"p">> := Start, <<"n">> := N} when is_integer(N), N >= 0 -> {ok, {page, Start, N}};
        _ -> {error, invalid_continuation}
    catch
        _:_ -> {error, invalid_continuation}
    end;
decode_cont(_) ->
    {error, invalid_continuation}.

%% Where a read resumes: a page start replays its page, then skips the
%% rows already delivered.
resume_at({next, C}) -> {C, 0};
resume_at({page, Start, N}) -> {Start, N}.

run_source(Db, Plan, Opts0) ->
    #{unnest := Unnest, post := Post} = Plan,
    #{residual := Residual, project := Project} = Post,
    Source = source_plan(Plan),
    Opts = with_deadline(Db, Source, Opts0),
    case Source of
        #{streams := true} ->
            ChunkSize = maps:get(chunk_size, Opts, ?SOURCE_PAGE),
            case decode_cont(maps:get(continuation, Opts, undefined)) of
                {ok, Cont} ->
                    {From, Skip} = resume_at(Cont),
                    case source_page(Db, Source, From, ChunkSize, Opts) of
                        {ok, Rows, Next, SourceMeta} ->
                            Frames = source_frames(Rows, Source, Unnest, Residual),
                            Out = lists:nthtail(min(Skip, length(Frames)),
                                                [project_frame(Project, F, Unnest) || F <- Frames]),
                            Meta = chunk_meta(next_cont(Next), length(Out),
                                              maps:remove(timeout, SourceMeta)),
                            case SourceMeta of
                                #{timeout := true} ->
                                    {error, {timeout, (maps:remove(has_more, Meta))#{rows => Out}}};
                                _ ->
                                    {ok, Out, Meta}
                            end;
                        {error, _} = Error ->
                            Error
                    end;
                {error, _} = Error ->
                    Error
            end;
        _ when is_map_key(continuation, Opts) ->
            {error, {unsupported, continuation}};
        #{served := Served} ->
            #{offset := Offset, limit := Limit} = Post,
            Need = case {Served, Limit} of
                {true, undefined} -> infinity;
                {true, _} -> Offset + Limit;
                {false, _} -> infinity
            end,
            Cap = maps:get(max_rows, Opts, ?SOURCE_MAX_ROWS),
            case collect_source(Db, Source, Unnest, Residual, Need, Cap, Served,
                                undefined, [], 0, Opts) of
                {ok, Frames, SourceMeta} ->
                    Post1 = case Served of
                        true -> Post#{order => undefined};
                        false -> Post
                    end,
                    Rows = finalize(Frames, Post1, Unnest),
                    {ok, Rows, #{has_more => false, count => length(Rows),
                                 source => SourceMeta}};
                {error, _} = Error ->
                    Error
            end
    end.

next_cont(undefined) -> undefined;
next_cont(C) -> encode_cont({next, C}).

%% A materializing plan cannot resume: a source that stops at the
%% deadline ends it with a timeout and no continuation.
collect_source(Db, Source, Unnest, Residual, Need, Cap, Served, Cont, Acc, N,
               Opts) ->
    case past(maps:get(deadline, Opts, infinity)) of
        true -> {error, {timeout, #{}}};
        false -> collect_page(Db, Source, Unnest, Residual, Need, Cap, Served, Cont, Acc, N, Opts)
    end.

collect_page(Db, Source, Unnest, Residual, Need, Cap, Served, Cont, Acc, N, Opts) ->
    case source_page(Db, Source, Cont, ?SOURCE_PAGE, Opts) of
        {ok, _Rows, _Next, #{timeout := true} = SourceMeta} ->
            {error, {timeout, #{source => maps:remove(timeout, SourceMeta)}}};
        {ok, Rows, Next, SourceMeta} ->
            Frames = source_frames(Rows, Source, Unnest, Residual),
            N1 = N + length(Frames),
            Acc1 = [Frames | Acc],
            if
                not Served andalso N1 > Cap ->
                    {error, {too_many_rows, Cap}};
                Need =/= infinity andalso N1 >= Need ->
                    {ok, lists:append(lists:reverse(Acc1)), SourceMeta};
                Next =:= undefined ->
                    {ok, lists:append(lists:reverse(Acc1)), SourceMeta};
                true ->
                    collect_source(Db, Source, Unnest, Residual, Need, Cap,
                                   Served, Next, Acc1, N1, Opts)
            end;
        {error, _} = Error ->
            Error
    end.

fold_source(Db, Plan, Opts0, Fun, Acc0) ->
    #{unnest := Unnest, post := Post} = Plan,
    #{residual := Residual, project := Project} = Post,
    case source_plan(Plan) of
        #{streams := true} = Source ->
            Opts = with_deadline(Db, Source, Opts0),
            ChunkSize = maps:get(chunk_size, Opts, 100),
            case decode_cont(maps:get(continuation, Opts, undefined)) of
                {ok, Cont} ->
                    fold_source_pages(Db, Source, Unnest, Residual, Project, ChunkSize,
                                      resume_at(Cont), Fun, Acc0, 0, Opts#{pin => true});
                {error, _} = Error ->
                    Error
            end;
        _ ->
            case run_source(Db, Plan, Opts0) of
                {ok, Rows, Meta} ->
                    {_, Acc} = fold_rows(Rows, Fun, Acc0),
                    {ok, Acc, Meta};
                {error, _} = Error ->
                    Error
            end
    end.

%% Pages are pinned: each one comes with a `page_start' that replays it
%% under the same snapshot, so a stop inside a page resumes at its first
%% undelivered row. The callback's `{stop, Acc}' consumes the row it was
%% given, `{stop_before, Acc}' does not; the deadline is checked before
%% each row is handed over, as `stop_before'.
fold_source_pages(Db, Source, Unnest, Residual, Project, ChunkSize, {From, Skip}, Fun,
                  Acc0, Count, Opts) ->
    case source_page(Db, Source, From, ChunkSize, Opts) of
        {ok, Rows, Next, SourceMeta0} ->
            SourceMeta = maps:without([timeout, page_start], SourceMeta0),
            Start = maps:get(page_start, SourceMeta0, undefined),
            Frames = source_frames(Rows, Source, Unnest, Residual),
            Out = [project_frame(Project, F, Unnest) || F <- Frames],
            Todo = lists:nthtail(min(Skip, length(Out)), Out),
            Deadline = maps:get(deadline, Opts, infinity),
            case deliver(Todo, Fun, Acc0, Deadline, 0) of
                {done, Acc} ->
                    Count1 = Count + length(Todo),
                    case {SourceMeta0, Next} of
                        {#{timeout := true}, _} ->
                            {timeout, Acc, chunk_meta(next_cont(Next), Count1, SourceMeta)};
                        {_, undefined} ->
                            ok = release(Source, Start),
                            {ok, Acc, chunk_meta(undefined, Count1, SourceMeta)};
                        _ ->
                            fold_source_pages(Db, Source, Unnest, Residual, Project,
                                              ChunkSize, {Next, 0}, Fun, Acc, Count1, Opts)
                    end;
                {Why, Acc, Delivered} ->
                    Meta = chunk_meta(within(Source, Start, Skip + Delivered, length(Out), Next),
                                      Count + Delivered, SourceMeta),
                    case Why of
                        stopped -> {ok, Acc, Meta};
                        deadline -> {timeout, Acc, Meta}
                    end
            end;
        {error, _} = Error ->
            Error
    end.

deliver([], _Fun, Acc, _Deadline, _N) ->
    {done, Acc};
deliver([Row | Rest], Fun, Acc0, Deadline, N) ->
    case past(Deadline) of
        true -> {deadline, Acc0, N};
        false ->
            case Fun(Row, Acc0) of
                {ok, Acc} -> deliver(Rest, Fun, Acc, Deadline, N + 1);
                {stop, Acc} -> {stopped, Acc, N + 1};
                {stop_before, Acc} -> {stopped, Acc, N}
            end
    end.

%% The continuation after `Done' rows of a page of `Total': the next
%% page when the page is used up, else a position inside it, which needs
%% the page's replayable start.
within(Source, Start, Done, Total, Next) when Done >= Total ->
    case Next of
        undefined -> ok = release(Source, Start), undefined;
        _ -> next_cont(Next)
    end;
within(_Source, undefined, _Done, _Total, _Next) ->
    %% a source without page starts cannot resume inside a page
    unresumable;
within(_Source, Start, Done, _Total, _Next) ->
    encode_cont({page, Start, Done}).

%% The source may drop what it pinned for a read that has ended.
release(_Source, undefined) -> ok;
release(#{module := Module, args := Args}, Start) ->
    _ = code:ensure_loaded(Module),
    case erlang:function_exported(Module, release, 2) of
        true -> _ = Module:release(Args, Start), ok;
        false -> ok
    end.

chunk_meta(undefined, Count, SourceMeta) ->
    #{has_more => false, count => Count, source => SourceMeta};
chunk_meta(unresumable, Count, SourceMeta) ->
    #{has_more => true, count => Count, source => SourceMeta};
chunk_meta(Next, Count, SourceMeta) ->
    #{has_more => true, continuation => Next, count => Count,
      source => SourceMeta}.

%%====================================================================
%% Residual evaluation (tagged paths, engine leaf semantics)
%%====================================================================

eval_cond({path, TaggedPath, Value}, Frame) ->
    case frame_value(TaggedPath, Frame) of
        {ok, Found} -> Found =:= Value;
        not_found -> false
    end;
eval_cond({compare, TaggedPath, Op, Value}, Frame) ->
    case frame_value(TaggedPath, Frame) of
        {ok, Found} -> compare_values(Found, Op, Value);
        not_found -> false
    end;
eval_cond({exists, TaggedPath}, Frame) ->
    frame_value(TaggedPath, Frame) =/= not_found;
eval_cond({missing, TaggedPath}, Frame) ->
    frame_value(TaggedPath, Frame) =:= not_found;
eval_cond({in, TaggedPath, Values}, Frame) ->
    case frame_value(TaggedPath, Frame) of
        {ok, Found} -> lists:member(Found, Values);
        not_found -> false
    end;
eval_cond({contains, TaggedPath, Value}, Frame) ->
    case frame_value(TaggedPath, Frame) of
        {ok, List} when is_list(List) -> lists:member(Value, List);
        _ -> false
    end;
eval_cond({prefix, TaggedPath, Prefix}, Frame) ->
    case frame_value(TaggedPath, Frame) of
        {ok, Found} when is_binary(Found) ->
            Size = byte_size(Prefix),
            case Found of
                <<Prefix:Size/binary, _/binary>> -> true;
                _ -> false
            end;
        _ ->
            false
    end;
eval_cond({regex, TaggedPath, Pattern}, Frame) ->
    case frame_value(TaggedPath, Frame) of
        {ok, Found} when is_binary(Found) ->
            re:run(Found, Pattern, [{capture, none}]) =:= match;
        _ ->
            false
    end;
eval_cond({'and', Conds}, Frame) ->
    lists:all(fun(Cond) -> eval_cond(Cond, Frame) end, Conds);
eval_cond({'or', Conds}, Frame) ->
    lists:any(fun(Cond) -> eval_cond(Cond, Frame) end, Conds);
eval_cond({'not', Cond}, Frame) ->
    not eval_cond(Cond, Frame).

%% Same-type-only comparisons, mirroring barrel_query:compare_values/3.
compare_values(A, '=/=', B) -> A =/= B;
compare_values(A, '==', B) -> A =:= B;
compare_values(A, Op, B) when is_number(A), is_number(B);
                              is_binary(A), is_binary(B) ->
    case Op of
        '<' -> A < B;
        '=<' -> A =< B;
        '>' -> A > B;
        '>=' -> A >= B
    end;
compare_values(_, _, _) ->
    false.

frame_value({b, Comps}, #{doc := Doc}) ->
    get_path(Doc, Comps);
frame_value({u, Comps}, #{elem := Elem}) ->
    case Elem of
        undefined -> not_found;
        _ -> get_path(Elem, Comps)
    end;
frame_value({score, Key}, #{score := Score}) ->
    case maps:find(Key, Score) of
        {ok, Value} -> {ok, Value};
        error -> not_found
    end.

get_path(Value, []) ->
    {ok, Value};
get_path(Map, [Key | Rest]) when is_map(Map), is_binary(Key) ->
    case maps:find(Key, Map) of
        {ok, Value} -> get_path(Value, Rest);
        error -> not_found
    end;
get_path(List, [Index | Rest]) when is_list(List), is_integer(Index),
                                    Index >= 0 ->
    case Index < length(List) of
        true -> get_path(lists:nth(Index + 1, List), Rest);
        false -> not_found
    end;
get_path(_Value, _Path) ->
    not_found.

%%====================================================================
%% Ordering (single key, stable, missing sorts as null)
%%====================================================================

sort_frames(Frames, undefined) ->
    Frames;
sort_frames(Frames, {Key, Direction}) ->
    Decorated = decorate(Frames, Key, 0, []),
    Sorted = lists:sort(
        fun({KA, IA, _}, {KB, IB, _}) ->
            case KA =:= KB of
                true -> IA =< IB;
                false when Direction =:= asc -> KA < KB;
                false -> KB < KA
            end
        end,
        Decorated),
    [Frame || {_, _, Frame} <- Sorted].

decorate([], _Key, _Index, Acc) ->
    lists:reverse(Acc);
decorate([Frame | Rest], Key, Index, Acc) ->
    SortValue = case frame_value(Key, Frame) of
        {ok, Value} -> Value;
        not_found -> null
    end,
    decorate(Rest, Key, Index + 1, [{SortValue, Index, Frame} | Acc]).

%%====================================================================
%% Projection
%%====================================================================

project_frame(star, #{doc := Doc, elem := Elem, score := Score},
              Unnest) ->
    Row0 = maps:merge(maps:remove(<<"_rev">>, Doc), Score),
    case Unnest of
        undefined -> Row0;
        #{alias := Alias} -> Row0#{Alias => Elem}
    end;
project_frame(Projections, #{doc := Doc} = Frame, _Unnest) ->
    Row0 = case maps:find(<<"id">>, Doc) of
        {ok, Id} -> #{<<"id">> => Id};
        error -> #{}
    end,
    lists:foldl(
        fun({Tag, Key, Name}, Row) ->
            case frame_value({Tag, Key}, Frame) of
                {ok, Value} -> Row#{Name => Value};
                not_found -> Row
            end
        end,
        Row0,
        Projections).
