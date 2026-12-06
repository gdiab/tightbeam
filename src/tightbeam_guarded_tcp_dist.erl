%% Copyright 2026 Tightbeam contributors.
%% SPDX-License-Identifier: Apache-2.0
%%
%% A loopback-only Erlang distribution carrier for the Sirius gateway.
%%
%% The VM starts this carrier with the public `nocookie` cookie.  Consequently
%% the listening socket returned from listen/1 must never reach dist_util until
%% Tightbeam.DistributionBootstrap has installed the real per-install cookie and
%% proved the selected process descriptor.  The gate process owns the listener
%% and accept loop.  While closed it accepts and immediately closes sockets.  To
%% open, it closes that entire listener generation (discarding its pending
%% backlog) and creates a fresh listener on the same loopback port.  A connection
%% queued before the cookie was installed therefore cannot cross the gate after
%% it opens.
-module(tightbeam_guarded_tcp_dist).

-export([listen/1, listen/2, accept/1, accept_connection/5,
         setup/5, close/1, select/1, address/0, is_node_name/1]).
-export([setopts/2, getopts/2]).
-export([ready/1, state/0]).
-export([gate_init/4]).

-include_lib("kernel/include/net_address.hrl").

-define(GATE, tightbeam_guarded_tcp_dist_gate).
-define(LOOPBACK, {127, 0, 0, 1}).
-define(HOST, "127.0.0.1").
-define(ACCEPT_TIMEOUT, 25).
-define(CALL_TIMEOUT, 5000).

listen(Name) ->
    listen(Name, ?HOST).

listen(Name, Host) ->
    case validate_boot_config(Host) of
        {ok, Port} ->
            case open_listener(Port) of
                {ok, Socket} ->
                    case erl_epmd:register_node(Name, Port, inet) of
                        {ok, Creation} ->
                            start_gate(Socket, Port, Creation);
                        Error ->
                            gen_tcp:close(Socket),
                            Error
                    end;
                Error ->
                    Error
            end;
        Error ->
            Error
    end.

start_gate(Socket, Port, Creation) ->
    Parent = self(),
    Gate = spawn(?MODULE, gate_init, [Parent, Socket, Port, Creation]),
    case gen_tcp:controlling_process(Socket, Gate) of
        ok ->
            Gate ! {listener_owner, Parent},
            receive
                {Gate, initialized} ->
                    Address = #net_address{
                        address = {?LOOPBACK, Port},
                        host = ?HOST,
                        protocol = tcp,
                        family = inet
                    },
                    {ok, {Gate, Address, Creation}}
            after ?CALL_TIMEOUT ->
                exit(Gate, kill),
                {error, guarded_carrier_init_timeout}
            end;
        Error ->
            exit(Gate, kill),
            gen_tcp:close(Socket),
            Error
    end.

accept(Gate) when is_pid(Gate) ->
    call(Gate, {attach_kernel, self()}).

accept_connection(AcceptPid, Socket, MyNode, Allowed, SetupTime) ->
    inet_tcp_dist:accept_connection(AcceptPid, Socket, MyNode, Allowed, SetupTime).

%% The production gateway is never a distribution client.  The separately
%% reviewed rpc/eval/remote client path has its own outbound-only carrier.
setup(Node, _Type, _MyNode, _LongOrShortNames, _SetupTime) ->
    spawn(fun() -> exit({shutdown, {outbound_distribution_refused, Node}}) end).

close(Gate) when is_pid(Gate) ->
    call(Gate, close).

setopts(Socket, Opts) ->
    inet_tcp_dist:setopts(Socket, Opts).

getopts(Socket, Opts) ->
    inet_tcp_dist:getopts(Socket, Opts).

select(Node) ->
    case split_node(Node) of
        {ok, ?HOST} -> true;
        _ -> false
    end.

address() ->
    #net_address{address = {?LOOPBACK, 0}, host = ?HOST,
                 protocol = tcp, family = inet}.

is_node_name(Node) ->
    case split_node(Node) of
        {ok, _Host} -> true;
        _ -> false
    end.

%% Called by Tightbeam.DistributionBootstrap only after set_cookie/1 and a
%% second exact-descriptor check.  Proof is nonsecret and retained solely to
%% bind the open listener generation to that descriptor.
ready(Proof) when is_map(Proof) ->
    case whereis(?GATE) of
        undefined -> {error, guarded_carrier_missing};
        Gate -> call(Gate, {ready, Proof})
    end;
ready(_) ->
    {error, invalid_guarded_carrier_proof}.

state() ->
    case whereis(?GATE) of
        undefined -> {error, guarded_carrier_missing};
        Gate -> call(Gate, state)
    end.

gate_init(Parent, Socket, Port, Creation) ->
    true = register(?GATE, self()),
    ParentMonitor = monitor(process, Parent),
    receive
        {listener_owner, Parent} ->
            Parent ! {self(), initialized},
            gate_loop(#{socket => Socket, port => Port, creation => Creation,
                        phase => closed, kernel => undefined, proof => undefined,
                        parent_monitor => ParentMonitor})
    after ?CALL_TIMEOUT ->
        gen_tcp:close(Socket),
        exit(listener_owner_timeout)
    end.

gate_loop(State0) ->
    State = handle_messages(State0),
    case State of
        #{phase := stopping} ->
            ok;
        #{socket := Socket, phase := Phase} ->
            case gen_tcp:accept(Socket, ?ACCEPT_TIMEOUT) of
                {ok, Accepted} when Phase =:= closed ->
                    %% Do not inspect a byte: this generation cannot enter OTP's
                    %% distribution handshake under any credential.
                    gen_tcp:close(Accepted),
                    gate_loop(State);
                {ok, Accepted} ->
                    gate_accept_ready(State, Accepted);
                {error, timeout} ->
                    gate_loop(State);
                {error, closed} ->
                    exit(listener_closed_without_transition);
                Error ->
                    exit({guarded_accept_failed, Error})
            end
    end.

handle_messages(State) ->
    receive
        {call, From, Ref, {attach_kernel, Kernel}} when is_pid(Kernel) ->
            case maps:get(kernel, State) of
                undefined ->
                    link(Kernel),
                    reply(From, Ref, self()),
                    handle_messages(State#{kernel => Kernel});
                Kernel ->
                    reply(From, Ref, self()),
                    handle_messages(State);
                _Other ->
                    reply(From, Ref, {error, guarded_kernel_conflict}),
                    handle_messages(State)
            end;
        {call, From, Ref, {ready, Proof}} ->
            {Reply, Next} = open_ready_generation(State, Proof),
            reply(From, Ref, Reply),
            handle_messages(Next);
        {call, From, Ref, state} ->
            reply(From, Ref, public_state(State)),
            handle_messages(State);
        {call, From, Ref, close} ->
            gen_tcp:close(maps:get(socket, State)),
            reply(From, Ref, ok),
            State#{phase => stopping};
        {'DOWN', ParentMonitor, process, _Parent, Reason} ->
            case maps:get(parent_monitor, State) of
                ParentMonitor -> exit({kernel_exit, Reason});
                _ -> handle_messages(State)
            end
    after 0 ->
        State
    end.

open_ready_generation(#{phase := closed, socket := Old, port := Port} = State, Proof) ->
    case validate_ready_proof(Proof, Port) of
        ok ->
            %% Closing the old socket is the generation fence: every connection
            %% queued while the literal nocookie was installed is discarded.
            ok = gen_tcp:close(Old),
            case open_listener(Port) of
                {ok, Fresh} ->
                    {ok, State#{socket => Fresh, phase => ready, proof => Proof}};
                Error ->
                    {{error, {guarded_listener_reopen_failed, Error}},
                     State#{phase => stopping}}
            end;
        Error ->
            {Error, State}
    end;
open_ready_generation(#{phase := ready, proof := Proof} = State, Proof) ->
    {ok, State};
open_ready_generation(State, _Proof) ->
    {{error, guarded_carrier_state_conflict}, State}.

gate_accept_ready(#{kernel := undefined} = State, Socket) ->
    gen_tcp:close(Socket),
    gate_loop(State);
gate_accept_ready(#{kernel := Kernel} = State, Socket) ->
    Kernel ! {accept, self(), Socket, inet, tcp},
    receive
        {Kernel, controller, Pid} ->
            flush_controller(Pid, Socket),
            gen_tcp:controlling_process(Socket, Pid),
            flush_controller(Pid, Socket),
            Pid ! {self(), controller},
            gate_loop(State);
        {Kernel, unsupported_protocol} ->
            gen_tcp:close(Socket),
            exit(unsupported_protocol)
    after ?CALL_TIMEOUT ->
        gen_tcp:close(Socket),
        exit(controller_timeout)
    end.

flush_controller(Pid, Socket) ->
    receive
        {tcp, Socket, Data} ->
            Pid ! {tcp, Socket, Data},
            flush_controller(Pid, Socket);
        {tcp_closed, Socket} ->
            Pid ! {tcp_closed, Socket},
            flush_controller(Pid, Socket)
    after 0 ->
        ok
    end.

validate_boot_config(?HOST) ->
    case {application:get_env(kernel, inet_dist_use_interface),
          application:get_env(kernel, inet_dist_listen_min),
          application:get_env(kernel, inet_dist_listen_max),
          net_kernel:epmd_module()} of
        {{ok, ?LOOPBACK}, {ok, Port}, {ok, Port}, erl_epmd}
          when is_integer(Port), Port > 0, Port < 65536 ->
            {ok, Port};
        _ ->
            {error, guarded_distribution_config_refused}
    end;
validate_boot_config(_) ->
    {error, guarded_distribution_non_loopback_host}.

open_listener(Port) ->
    gen_tcp:listen(Port, [binary, {active, false}, {packet, 2},
                          {nodelay, true}, {reuseaddr, true}, {backlog, 128},
                          {ip, ?LOOPBACK}]).

validate_ready_proof(Proof, ListenerPort) ->
    Required = [install_root, source_commit, source_tree, build,
                package_sha256, executable, owned_pid, owned_command,
                owned_start, node, epmd_port, distribution_port],
    case lists:all(fun(Key) -> valid_proof_value(Key, maps:get(Key, Proof, undefined)) end,
                   Required) of
        true ->
            case {maps:get(node, Proof), maps:get(distribution_port, Proof),
                  erlang:get_cookie()} of
                {Node, ListenerPort, Cookie}
                  when Node =:= node(), Cookie =/= nocookie -> ok;
                _ -> {error, guarded_carrier_proof_mismatch}
            end;
        false ->
            {error, invalid_guarded_carrier_proof}
    end.

valid_proof_value(build, Value) -> is_integer(Value) andalso Value > 0;
valid_proof_value(owned_pid, Value) -> is_integer(Value) andalso Value > 0;
valid_proof_value(epmd_port, Value) -> is_integer(Value) andalso Value > 0 andalso Value < 65536;
valid_proof_value(distribution_port, Value) -> is_integer(Value) andalso Value > 0 andalso Value < 65536;
valid_proof_value(node, Value) -> is_atom(Value) andalso Value =/= nonode@nohost;
valid_proof_value(source_commit, Value) -> is_hex_binary(Value, 40);
valid_proof_value(source_tree, Value) -> is_hex_binary(Value, 40);
valid_proof_value(package_sha256, Value) -> is_hex_binary(Value, 64);
valid_proof_value(_Key, Value) -> is_binary(Value) andalso byte_size(Value) > 0.

is_hex_binary(Value, Size) when is_binary(Value), byte_size(Value) =:= Size ->
    lists:all(fun(C) -> (C >= $0 andalso C =< $9) orelse
                        (C >= $a andalso C =< $f) end,
              binary_to_list(Value));
is_hex_binary(_, _) ->
    false.

public_state(State) ->
    #{phase => maps:get(phase, State),
      port => maps:get(port, State),
      creation => maps:get(creation, State),
      proof => maps:get(proof, State)}.

split_node(Node) when is_atom(Node) ->
    case string:split(atom_to_list(Node), "@", all) of
        [_Name, Host] -> {ok, Host};
        _ -> error
    end;
split_node(_) ->
    error.

call(Gate, Request) ->
    Ref = make_ref(),
    Gate ! {call, self(), Ref, Request},
    receive
        {Ref, Reply} -> Reply;
        {'EXIT', Gate, Reason} -> {error, {guarded_carrier_exit, Reason}}
    after ?CALL_TIMEOUT ->
        {error, guarded_carrier_timeout}
    end.

reply(To, Ref, Reply) ->
    To ! {Ref, Reply}.

