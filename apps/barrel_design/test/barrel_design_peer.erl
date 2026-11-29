%% Test helper: peer nodes running barrel_docdb and barrel_design over
%% TCP or QUIC distribution, each with its own data directories and its
%% own barrel_design env (trust list, signing key). Modelled on
%% barrel_docdb's barrel_dist_peer: the test node drives the peers
%% through the peer control channel and needs no distribution itself.
-module(barrel_design_peer).

-export([start/4, restart/2, stop/1, call/4, node/1, carrier/1, set_env/3]).

-define(HOST, "127.0.0.1").

%% Start one peer per `{Label, DesignEnv}' over Carrier.
start(Carrier, Prefix, Specs, Dir) ->
    Certs = certs(Carrier, Dir),
    Unique = integer_to_list(erlang:unique_integer([positive])),
    Peers0 = [#{carrier => Carrier, certs => Certs, dir => Dir, label => Label, env => Env,
                name => Prefix ++ "_" ++ atom_to_list(Label) ++ "_" ++ Unique,
                port => free_port()}
              || {Label, Env} <- Specs],
    Peers = [boot(S) || S <- Peers0],
    [configure(P, Peers) || P <- Peers],
    [start_apps(P) || P <- Peers],
    maps:from_list([{L, P} || #{label := L} = P <- Peers]).

%% Bring a stopped peer back under its name, port and data directories.
restart(Peer, All) ->
    stop(Peer),
    New = boot(Peer),
    Table = [case P of #{name := N} when N =:= map_get(name, Peer) -> New; _ -> P end
             || P <- maps:values(All)],
    configure(New, Table),
    start_apps(New),
    New.

stop(Peers) when is_map(Peers), not is_map_key(peer, Peers) ->
    [stop(P) || P <- maps:values(Peers)],
    ok;
stop(#{peer := Pid}) ->
    try peer:stop(Pid) catch _:_ -> ok end,
    ok.

call(#{peer := Pid}, M, F, A) ->
    peer:call(Pid, M, F, A, 120000).

node(#{node := Node}) -> Node.

%% Change a peer's barrel_design env at run time.
set_env(P, Key, Value) ->
    ok = call(P, application, set_env, [barrel_design, Key, Value]).

carrier(Peer) ->
    case call(Peer, init, get_argument, [proto_dist]) of
        {ok, [["quic"]]} -> quic;
        error -> tcp;
        {ok, Other} -> {other, Other}
    end.

%%====================================================================
%% Internal
%%====================================================================

boot(#{carrier := Carrier, name := Name, port := Port, certs := Certs} = Spec) ->
    Args = dist_args(Carrier, Port, Certs)
        ++ ["-setcookie", "barrel_design_test"]
        ++ lists:append([["-pa", P] || P <- code:get_path()]),
    %% a loaded host can take far longer than peer's 15 s default to boot
    {ok, Pid, Node} = peer:start(#{name => list_to_atom(Name), host => ?HOST,
                                   longnames => true, connection => standard_io,
                                   args => Args, wait_boot => 120000}),
    Spec#{peer => Pid, node => Node}.

dist_args(tcp, _Port, _Certs) ->
    [];
dist_args(quic, Port, #{cert := Cert, key := Key}) ->
    ["-proto_dist", "quic", "-epmd_module", "quic_epmd", "-start_epmd", "false",
     "-quic_dist_port", integer_to_list(Port),
     "-quic_dist_cert", Cert, "-quic_dist_key", Key].

configure(#{carrier := tcp}, _Peers) ->
    ok;
configure(#{carrier := quic, certs := #{cert := Cert, key := Key}} = P, Peers) ->
    Table = [{N, {?HOST, Port}} || #{node := N, port := Port} <- Peers],
    ok = call(P, application, set_env,
              [quic, dist, [{cert_file, Cert}, {key_file, Key},
                            {verify, verify_none},
                            {discovery_module, quic_discovery_static},
                            {nodes, Table}]]),
    {ok, _} = call(P, application, ensure_all_started, [quic]),
    {ok, _} = call(P, quic_discovery_static, init, [[{nodes, Table}]]),
    ok.

start_apps(#{name := Name, dir := Dir, env := Env} = P) ->
    Base = filename:join(Dir, Name),
    ok = filelib:ensure_path(Base),
    %% load first: loading reapplies the .app env over an earlier set_env
    _ = call(P, application, load, [barrel_docdb]),
    ok = call(P, application, set_env, [barrel_docdb, data_dir, filename:join(Base, "docdb")]),
    _ = call(P, application, load, [barrel_design]),
    ok = call(P, application, set_env, [barrel_design, data_dir, filename:join(Base, "design")]),
    maps:foreach(fun(K, V) -> ok = set_env(P, K, V) end,
                 maps:merge(#{discover_ms => 100, statement_poll_ms => 100,
                              reconcile_ms => 300}, Env)),
    {ok, _} = call(P, application, ensure_all_started, [barrel_design]),
    ok.

certs(tcp, _Dir) ->
    #{};
certs(quic, Dir) ->
    Rsa = [{key, {rsa, 2048, 65537}}],
    CertDir = filename:join(Dir, "certs"),
    ok = filelib:ensure_path(CertDir),
    #{server_config := Conf} =
        public_key:pkix_test_data(#{server_chain => #{root => Rsa, intermediates => [], peer => Rsa},
                                    client_chain => #{root => Rsa, intermediates => [], peer => Rsa}}),
    CertDer = proplists:get_value(cert, Conf),
    {KeyType, KeyDer} = proplists:get_value(key, Conf),
    Cert = filename:join(CertDir, "cert.pem"),
    Key = filename:join(CertDir, "key.pem"),
    ok = file:write_file(Cert, public_key:pem_encode([{'Certificate', CertDer, not_encrypted}])),
    ok = file:write_file(Key, public_key:pem_encode([{KeyType, KeyDer, not_encrypted}])),
    #{cert => Cert, key => Key}.

free_port() ->
    {ok, S} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(S),
    ok = gen_udp:close(S),
    Port.
