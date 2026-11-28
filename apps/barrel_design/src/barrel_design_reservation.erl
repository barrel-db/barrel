%% @private Holds barrel_design's data_dir as a docdb reserved path.
%%
%% Started first: when the reservation is refused, barrel_design does not
%% start and touches no file. When docdb's path registry restarts, the
%% reservation is lost with it; this process exits so everything started
%% after it stops, then reserves again on restart.
-module(barrel_design_reservation).
-behaviour(gen_server).

-export([start_link/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) ->
    Root = barrel_design_store:root(),
    case barrel_docdb:reserve_path(Root) of
        ok ->
            Mon = erlang:monitor(process, barrel_docdb_paths),
            {ok, #{root => Root, mon => Mon}};
        {error, Reason} ->
            logger:error("barrel_design: data_dir ~s refused: ~p", [Root, Reason]),
            {stop, {data_dir_refused, Root, Reason}}
    end.

handle_call(_Msg, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info({'DOWN', Mon, process, _, _}, #{mon := Mon} = S) ->
    {stop, {shutdown, paths_registry_restarted}, S};
handle_info(_Info, S) ->
    {noreply, S}.
