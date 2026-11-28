%% @doc Registered BQL FROM sources.
%%
%% An application that serves rows of its own (a materialized view, for
%% example) registers a module under a name, and BQL reaches it as
%% `FROM name(args...) AS v'. docdb never depends on that application:
%% the registry maps a binary name to the module, and the executor
%% calls the callbacks below.
%%
%% `run/4' receives the WHERE conditions in `barrel_query:match/2'
%% shape. It may use any of them to narrow what it reads, but the
%% executor re-applies all of them to the rows it returns, so a source
%% that narrows too little only costs time. A source that returns rows
%% in a known order says so through `ordered/2'; the executor then
%% streams `ORDER BY' on that order instead of sorting.
%%
%% Deadlines: the executor fixes one absolute `deadline' (monotonic
%% milliseconds) per call, from the caller's `deadline' or `timeout_ms',
%% else from `default_timeout/2', and passes it in the options of every
%% page. A source that reaches it returns the rows it has with
%% `timeout => true' in the meta, and a continuation when it can resume.
%%
%% Resuming inside a page: when a fold reads a source, the options carry
%% `pin => true'. A source that can replay a page exactly (under a
%% snapshot) returns `page_start' in the meta, a continuation for the
%% page's first row; the executor then resumes a fold that stopped inside
%% a page at its first undelivered row. `release/2' is called with that
%% value once the read has ended.
-module(barrel_bql_source).

-export([register/2, unregister/1, lookup/1, names/0]).

-callback init_args(Positional :: [term()], Named :: #{binary() => term()}) ->
    {ok, Args :: map()} | {error, Reason :: term()}.

-callback run(Db :: binary() | pid(), Args :: map(),
              Query :: #{where := [term()],
                         order := undefined | {[binary() | integer()], asc | desc}
                                | term(),
                         limit := undefined | non_neg_integer(),
                         offset := non_neg_integer(),
                         chunk_size := pos_integer(),
                         continuation => term()},
              Opts :: map()) ->
    {ok, Rows :: [map()], Meta :: map()} | {error, term()}.

-callback ordered(Args :: map(), Order :: {[binary() | integer()], asc | desc}) ->
    boolean().

-callback explain(Args :: map(), Query :: map()) -> map().

-callback default_timeout(Db :: binary() | pid(), Args :: map()) ->
    non_neg_integer() | infinity.

-callback release(Args :: map(), PageStart :: term()) -> ok.

-optional_callbacks([ordered/2, explain/2, default_timeout/2, release/2]).

-define(BUILTIN, [<<"vector_top_k">>, <<"bm25_top_k">>, <<"hybrid_top_k">>]).

%% @doc Register Module as the FROM source Name. Built-in table
%% functions cannot be replaced.
-spec register(binary(), module()) -> ok | {error, builtin | invalid_name}.
register(Name, Module) when is_binary(Name), is_atom(Module) ->
    case lists:member(Name, ?BUILTIN) of
        true -> {error, builtin};
        false ->
            case valid_name(Name) of
                true -> persistent_term:put({?MODULE, Name}, Module);
                false -> {error, invalid_name}
            end
    end.

-spec unregister(binary()) -> ok.
unregister(Name) when is_binary(Name) ->
    _ = persistent_term:erase({?MODULE, Name}),
    ok.

-spec lookup(binary()) -> {ok, module()} | error.
lookup(Name) when is_binary(Name) ->
    case persistent_term:get({?MODULE, Name}, undefined) of
        undefined -> error;
        Module -> {ok, Module}
    end.

-spec names() -> [binary()].
names() ->
    lists:sort([Name || {{?MODULE, Name}, _} <- persistent_term:get()]).

valid_name(<<C, Rest/binary>>) when C >= $a, C =< $z ->
    lists:all(fun(B) -> (B >= $a andalso B =< $z) orelse (B >= $0 andalso B =< $9)
                        orelse B =:= $_ end, binary_to_list(Rest));
valid_name(_) ->
    false.
