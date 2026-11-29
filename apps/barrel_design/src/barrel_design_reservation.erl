%% @private Holds barrel_design's data_dir as a docdb reserved path.
%%
%% Started first: when the reservation is refused, barrel_design does not
%% start and touches no file. The reservation is watched on the registry
%% process that granted it; when that process goes, the reservation is
%% lost with it, and this process exits so everything started after it
%% stops, then reserves again on restart. A store opens only after
%% held/0 confirms the reservation at the running registry.
-module(barrel_design_reservation).
-behaviour(gen_server).

-export([start_link/0, held/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

%% how long a start waits for docdb's path registry
-define(BUDGET_MS, 2000).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc Whether the running registry has the root reserved by this
%% process (or by the `reserved_paths' setting).
-spec held() -> boolean().
held() ->
    Root = barrel_design_store:root(),
    try barrel_docdb:path_reservation(Root) of
        static -> true;
        {ok, Pid} -> Pid =:= whereis(?MODULE);
        none -> false
    catch
        exit:_ -> false
    end.

init([]) ->
    Root = barrel_design_store:root(),
    case reserve(Root, erlang:monotonic_time(millisecond) + ?BUDGET_MS) of
        {ok, Watch} ->
            {ok, #{root => Root, watch => Watch}};
        {error, Reason} ->
            logger:error("barrel_design: data_dir ~s refused: ~p", [Root, Reason]),
            {stop, {data_dir_refused, Root, Reason}}
    end.

reserve(Root, Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Left > 0 andalso barrel_docdb:reserve_path_watched(Root, Left) of
        {ok, _} = Ok -> Ok;
        {error, registry_unavailable} -> timer:sleep(10), reserve(Root, Deadline);
        {error, _} = Error -> Error;
        false -> {error, registry_unavailable}
    end.

handle_call(_Msg, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({'DOWN', Watch, process, _, _}, #{watch := Watch} = S) ->
    {stop, {shutdown, paths_registry_restarted}, S};
handle_info(_Info, S) ->
    {noreply, S}.
