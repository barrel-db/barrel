%% @private
-module(barrel_design_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

%% The reservation comes first and the rest depends on it: no store is
%% opened without it, and losing it stops everything after it. The table
%% of bound guest jobs belongs to this process, so a restarted slot
%% manager finds the jobs its predecessor bound.
init([]) ->
    ok = barrel_design_slots:new_jobs_table(),
    Children = [
        #{id => barrel_design_reservation,
          start => {barrel_design_reservation, start_link, []}},
        #{id => barrel_design_modules,
          start => {barrel_design_modules, start_link, []}},
        #{id => barrel_design_slots,
          start => {barrel_design_slots, start_link, []}},
        #{id => barrel_design_dbs,
          start => {barrel_design_dbs, start_link, []}, shutdown => 30000}
    ],
    {ok, {#{strategy => rest_for_one, intensity => 10, period => 60}, Children}}.
