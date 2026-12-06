defmodule Tightbeam.DistributionClient do
  @moduledoc """
  In-VM setup for descriptor-fenced Sirius diagnostic clients.

  The future reviewed launcher starts the client VM with `-nocookie -hidden
  -dist_listen false`, a unique node name, and exact loopback EPMD settings. It
  then calls this module. Cookie bytes are read from the one protected per-install
  file and passed only to `erlang:set_cookie/2`; they are never returned or logged.
  """

  import Bitwise

  @static_schema "tightbeam-guarded-distribution/v1"
  @runtime_schema "tightbeam-guarded-runtime/v1"
  @loopback "127.0.0.1"
  @cookie_min 20
  @cookie_max 255
  @static_keys ~w(schema installRoot sourceCommit sourceTree build packageSha256 executable
                  node epmdAddress epmdPort distributionPort cookieFile runtimeDescriptor)
  @runtime_keys ~w(schema installRoot sourceCommit sourceTree build packageSha256 executable
                   ownedPid ownedCommand ownedStart node epmdAddress epmdPort distributionPort)

  @doc "Run one noninteractive RPC after exact target and cookie setup."
  def rpc(static_descriptor, module, function, arguments)
      when is_atom(module) and is_atom(function) and is_list(arguments) do
    with {:ok, target} <- prepare(static_descriptor) do
      :rpc.call(target, module, function, arguments)
    end
  end

  @doc "Evaluate an expression on the fenced target after exact setup."
  def eval(static_descriptor, expression) when is_binary(expression) do
    rpc(static_descriptor, Code, :eval_string, [expression])
  end

  @doc "Start George's TTY-only remote shell in code after exact setup."
  def remote(static_descriptor) do
    with :ok <- tty?(),
         {:ok, target} <- prepare(static_descriptor) do
      :shell.start_interactive({:remote, target})
    end
  end

  @doc false
  def prepare(static_descriptor) do
    with :ok <- client_shape(),
         {:ok, static} <- read_json_regular(static_descriptor, @static_schema),
         :ok <- exact_keys(static, @static_keys),
         :ok <- static_shape(static),
         :ok <- client_discovery(static),
         {:ok, runtime_path} <-
           absolute_member(static["runtimeDescriptor"], static["installRoot"]),
         {:ok, runtime} <- read_json_regular(runtime_path, @runtime_schema),
         :ok <- exact_keys(runtime, @runtime_keys),
         :ok <- runtime_matches_static(runtime, static),
         :ok <- live_target(runtime),
         :ok <- discovered_target(runtime),
         {:ok, cookie_path} <- absolute_member(static["cookieFile"], static["installRoot"]),
         {:ok, cookie} <- read_cookie(cookie_path, static_descriptor),
         {:ok, target} <- target_node(runtime["node"]),
         true <-
           :erlang.set_cookie(target, String.to_atom(cookie)) or {:error, :cookie_install_failed},
         :ok <- live_target(runtime) do
      {:ok, target}
    else
      {:error, _} = error -> error
      false -> {:error, :guarded_client_refused}
      _ -> {:error, :guarded_client_refused}
    end
  rescue
    _ -> {:error, :guarded_client_refused}
  end

  defp client_shape do
    with true <- node() != :nonode@nohost or {:error, :client_not_distributed},
         true <- :erlang.get_cookie() == :nocookie or {:error, :client_cookie_not_nocookie},
         {:ok, [[~c"false"]]} <- :init.get_argument(:dist_listen),
         {:ok, [[]]} <- :init.get_argument(:hidden) do
      :ok
    else
      {:error, _} = error -> error
      _ -> {:error, :client_epmd_config}
    end
  end

  defp client_discovery(static) do
    with port when is_integer(port) and port > 0 and port < 65_536 <- static["epmdPort"] do
      expected_port = Integer.to_string(port)

      with @loopback <- static["epmdAddress"],
           @loopback <- System.get_env("ERL_EPMD_ADDRESS"),
           ^expected_port <- System.get_env("ERL_EPMD_PORT"),
           :erl_epmd <- :net_kernel.epmd_module() do
        :ok
      else
        _ -> {:error, :client_epmd_config}
      end
    else
      _ -> {:error, :client_epmd_config}
    end
  end

  defp read_json_regular(path, schema) when is_binary(path) do
    with true <- Path.type(path) == :absolute or {:error, :descriptor_path},
         :ok <- directory_chain(Path.dirname(path)),
         {:ok, stat} <- File.lstat(path),
         true <- stat.type == :regular or {:error, :descriptor_type},
         {:ok, bytes} <- File.read(path),
         {:ok, value} <- JSON.decode(bytes),
         true <- (is_map(value) and value["schema"] == schema) or {:error, :descriptor_schema} do
      {:ok, value}
    else
      {:error, _} = error -> error
      false -> {:error, :descriptor_invalid}
    end
  end

  defp read_json_regular(_, _), do: {:error, :descriptor_path}

  defp exact_keys(value, keys) do
    if Enum.sort(Map.keys(value)) == Enum.sort(keys),
      do: :ok,
      else: {:error, :descriptor_keys}
  end

  defp static_shape(static) do
    with root when is_binary(root) and root != "" <- static["installRoot"],
         true <- Path.type(root) == :absolute or {:error, :install_root},
         :ok <- hex(static["sourceCommit"], 40),
         :ok <- hex(static["sourceTree"], 40),
         build when is_integer(build) and build > 0 <- static["build"],
         :ok <- hex(static["packageSha256"], 64),
         executable when is_binary(executable) <- static["executable"],
         {:ok, _} <- absolute_member(executable, root),
         distribution_port
         when is_integer(distribution_port) and distribution_port > 0 and
                distribution_port < 65_536 <- static["distributionPort"] do
      :ok
    else
      {:error, _} = error -> error
      _ -> {:error, :descriptor_shape}
    end
  end

  defp runtime_matches_static(runtime, static) do
    pairs = [
      {"installRoot", "installRoot"},
      {"sourceCommit", "sourceCommit"},
      {"sourceTree", "sourceTree"},
      {"build", "build"},
      {"packageSha256", "packageSha256"},
      {"executable", "executable"},
      {"node", "node"},
      {"epmdAddress", "epmdAddress"},
      {"epmdPort", "epmdPort"},
      {"distributionPort", "distributionPort"}
    ]

    if Enum.all?(pairs, fn {runtime_key, static_key} ->
         runtime[runtime_key] == static[static_key]
       end) and runtime["epmdAddress"] == @loopback,
       do: :ok,
       else: {:error, :runtime_static_mismatch}
  end

  defp live_target(runtime) do
    with pid when is_integer(pid) and pid > 0 <- runtime["ownedPid"],
         command when is_binary(command) and command != "" <- runtime["ownedCommand"],
         started when is_binary(started) and started != "" <- runtime["ownedStart"],
         executable when is_binary(executable) <- runtime["executable"],
         {:ok, actual_executable} <- File.read_link("/proc/#{pid}/exe"),
         true <- Path.expand(actual_executable) == executable or {:error, :target_executable},
         {:ok, ^command} <- ps_field(pid, "command"),
         {:ok, ^started} <- ps_field(pid, "lstart") do
      :ok
    else
      {:error, _} = error -> error
      _ -> {:error, :target_identity}
    end
  end

  defp discovered_target(runtime) do
    with {:ok, name, host} <- split_target(runtime["node"]),
         {127, 0, 0, 1} <- parse_loopback(host),
         {:port, port, _version} <- :erl_epmd.port_please(name, host),
         true <- port == runtime["distributionPort"] or {:error, :distribution_port_mismatch} do
      :ok
    else
      {:error, _} = error -> error
      _ -> {:error, :target_discovery}
    end
  end

  defp ps_field(pid, field) do
    case System.cmd("ps", ["-ww", "-o", "#{field}=", "-p", Integer.to_string(pid)],
           env: [{"LC_ALL", "C"}],
           stderr_to_stdout: false
         ) do
      {value, 0} ->
        case String.trim(value) do
          "" -> {:error, :target_field}
          trimmed -> {:ok, trimmed}
        end

      _ ->
        {:error, :target_field}
    end
  end

  defp read_cookie(path, descriptor_path) do
    with {:ok, stat} <- File.lstat(path),
         {:ok, descriptor_stat} <- File.lstat(descriptor_path),
         {:ok, parent_stat} <- File.lstat(Path.dirname(path)),
         true <- stat.type == :regular or {:error, :cookie_type},
         true <- band(stat.mode, 0o777) == 0o600 or {:error, :cookie_permissions},
         true <-
           (parent_stat.type == :directory and band(parent_stat.mode, 0o777) == 0o700) or
             {:error, :cookie_parent},
         true <- stat.uid == descriptor_stat.uid or {:error, :cookie_owner},
         true <- stat.size in @cookie_min..@cookie_max or {:error, :cookie_size},
         {:ok, bytes} <- File.read(path),
         true <- valid_cookie?(bytes) or {:error, :cookie_form} do
      {:ok, bytes}
    else
      {:error, _} = error -> error
      false -> {:error, :cookie_invalid}
    end
  end

  defp valid_cookie?(bytes) do
    byte_size(bytes) in @cookie_min..@cookie_max and
      Enum.all?(:binary.bin_to_list(bytes), fn byte ->
        byte in ?A..?Z or byte in ?a..?z or byte in ?0..?9 or byte == ?_
      end)
  end

  defp absolute_member(path, root) when is_binary(path) and is_binary(root) do
    expanded = Path.expand(path)
    relative = Path.relative_to(expanded, root)

    if path == expanded and relative != ".." and not String.starts_with?(relative, "../") and
         Path.type(relative) == :relative,
       do: {:ok, expanded},
       else: {:error, :path_outside_install}
  end

  defp absolute_member(_, _), do: {:error, :path_outside_install}

  defp target_node(name) when is_binary(name) and name != "" do
    if String.ends_with?(name, "@127.0.0.1") and Atom.to_string(node()) != name,
      do: {:ok, String.to_atom(name)},
      else: {:error, :target_node}
  end

  defp target_node(_), do: {:error, :target_node}

  defp tty? do
    case {:io.columns(), :io.rows()} do
      {{:ok, _}, {:ok, _}} -> :ok
      _ -> {:error, :remote_requires_tty}
    end
  end

  defp split_target(name) when is_binary(name) do
    case String.split(name, "@", parts: 2) do
      [local, host] when local != "" and host != "" -> {:ok, local, host}
      _ -> {:error, :target_node}
    end
  end

  defp split_target(_), do: {:error, :target_node}

  defp parse_loopback(@loopback), do: {127, 0, 0, 1}
  defp parse_loopback(_), do: :error

  defp hex(value, size) when is_binary(value) and byte_size(value) == size do
    if String.match?(value, ~r/\A[0-9a-f]+\z/), do: :ok, else: {:error, :invalid_hex}
  end

  defp hex(_, _), do: {:error, :invalid_hex}

  defp directory_chain("/"), do: :ok

  defp directory_chain(path) do
    with :ok <- directory_chain(Path.dirname(path)),
         {:ok, %{type: :directory}} <- File.lstat(path) do
      :ok
    else
      _ -> {:error, :symlinked_or_invalid_ancestor}
    end
  end
end
