%% Test transport whose endpoints are `#{url, db}': it records each
%% endpoint it is given, then delegates to the local transport on `db'.
-module(barrel_rep_url_transport).

-export([start/0, seen/0, stop/0]).
-export([get_doc/3, put_version/5, diff_versions/2, get_changes/3,
         get_local_doc/2, put_local_doc/3, delete_local_doc/2,
         db_info/1, sync_hlc/2]).

-define(L, barrel_rep_transport_local).

start() ->
    ?MODULE = ets:new(?MODULE, [named_table, public, set]),
    ok.

%% The distinct endpoints received so far.
seen() ->
    lists:usort([E || {E} <- ets:tab2list(?MODULE)]).

stop() ->
    true = ets:delete(?MODULE),
    ok.

get_doc(E, Id, Opts) -> ?L:get_doc(db(E), Id, Opts).
put_version(E, Doc, Token, VV, Del) -> ?L:put_version(db(E), Doc, Token, VV, Del).
diff_versions(E, Tokens) -> ?L:diff_versions(db(E), Tokens).
get_changes(E, Since, Opts) -> ?L:get_changes(db(E), Since, Opts).
get_local_doc(E, Id) -> ?L:get_local_doc(db(E), Id).
put_local_doc(E, Id, Doc) -> ?L:put_local_doc(db(E), Id, Doc).
delete_local_doc(E, Id) -> ?L:delete_local_doc(db(E), Id).
db_info(E) -> ?L:db_info(db(E)).
sync_hlc(E, Hlc) -> ?L:sync_hlc(db(E), Hlc).

db(#{db := Db} = E) ->
    _ = ets:whereis(?MODULE) =/= undefined andalso ets:insert(?MODULE, {E}),
    Db.
