defmodule Tightbeam.DistributionBootstrap do
  @moduledoc """
  Fail-closed bootstrap for the optional Sirius loopback diagnostic carrier.

  The feature is disabled by default. A reviewed Sirius release may enable it
  with an immutable, nonsecret installation descriptor. The descriptor does not
  contain the Erlang cookie. This module validates the exact selected install and
  current OS process, validates and reads the single protected cookie file inside
  the VM, installs that cookie, revalidates the process descriptor, and only then
  opens `tightbeam_guarded_tcp_dist`.

  Cookie bytes are never returned, logged, placed in an exception, persisted by
  this module, or accepted through argv/environment/config values.
  """

  import Bitwise

  @descriptor_schema "tightbeam-guarded-distribution/v1"
  @runtime_schema "tightbeam-guarded-runtime/v1"
  @proof_key {__MODULE__, :proof}
  @loopback "127.0.0.1"
  @cookie_min 20
  @cookie_max 255

  @required_keys ~w(schema installRoot sourceCommit sourceTree build packageSha256 executable
                    node epmdAddress epmdPort cookieFile runtimeDescriptor)
  @required_keys @required_keys ++ ["distributionPort"]

  @type proof :: %{
          install_root: String.t(),
          source_commit: String.t(),
          source_tree: String.t(),
          build: pos_integer(),
          package_sha256: String.t(),
          executable: String.t(),
          owned_pid: pos_integer(),
          owned_command: String.t(),
          owned_start: String.t(),
          node: node(),
          epmd_port: pos_integer(),
          distribution_port: pos_integer()
        }

  @doc "Bootstrap the guarded carrier when its default-off flag is enabled."
  @spec run(map()) :: :ok | {:error, {:guarded_distribution, String.t()}}
  def run(config) do
    if Application.get_env(:tightbeam, :guarded_distribution, false) == true do
      with {:ok, descriptor_path} <- configured_descriptor_path(),
           {:ok, descriptor} <- read_descriptor(descriptor_path),
           {:ok, static} <-
             validate_static_descriptor(descriptor_path, descriptor, config, runtime_context()),
           {:ok, process} <- current_process(static.executable),
           proof <- proof(static, process),
           :ok <- validate_process_unchanged(proof),
           :ok <- write_runtime_descriptor(static.runtime_descriptor, proof),
           {:ok, cookie} <- read_cookie(static.cookie_file, static.install_root, descriptor_path),
           :ok <- install_cookie(cookie),
           :ok <- validate_process_unchanged(proof),
           :ok <- ready_carrier(proof) do
        :persistent_term.put(@proof_key, proof)
        :ok
      else
        {:error, reason} -> {:error, {:guarded_distribution, message(reason)}}
      end
    else
      :persistent_term.erase(@proof_key)
      :ok
    end
  end

  @doc "Nonsecret descriptor fields to merge into gateway.json after bootstrap."
  @spec gateway_fields() :: map()
  def gateway_fields do
    case :persistent_term.get(@proof_key, nil) do
      nil ->
        %{}

      proof ->
        %{
          guardedDistribution: @runtime_schema,
          installRoot: proof.install_root,
          sourceCommit: proof.source_commit,
          sourceTree: proof.source_tree,
          build: proof.build,
          packageSha256: proof.package_sha256,
          executable: proof.executable,
          ownedPid: Integer.to_string(proof.owned_pid),
          ownedCommand: proof.owned_command,
          ownedStart: proof.owned_start,
          node: Atom.to_string(proof.node),
          epmdAddress: @loopback,
          epmdPort: proof.epmd_port,
          distributionPort: proof.distribution_port
        }
    end
  end

  @doc false
  def validate_descriptor(descriptor_path, descriptor, config),
    do: validate_static_descriptor(descriptor_path, descriptor, config, runtime_context())

  @doc false
  def validate_descriptor(descriptor_path, descriptor, config, context),
    do: validate_static_descriptor(descriptor_path, descriptor, config, context)

  defp configured_descriptor_path do
    case Application.get_env(:tightbeam, :guarded_distribution_descriptor) do
      path when is_binary(path) and path != "" ->
        if Path.type(path) == :absolute,
          do: {:ok, path},
          else: {:error, :descriptor_path_missing}

      _ ->
        {:error, :descriptor_path_missing}
    end
  end

  defp read_descriptor(path) do
    with {:ok, stat} <- File.lstat(path),
         true <- stat.type == :regular or {:error, :descriptor_not_regular},
         true <-
           permissions(stat) in [0o400, 0o440, 0o600, 0o640] or
             {:error, :descriptor_permissions},
         {:ok, bytes} <- File.read(path),
         {:ok, descriptor} <- JSON.decode(bytes),
         true <- is_map(descriptor) or {:error, :descriptor_not_object} do
      {:ok, descriptor}
    else
      {:error, reason} -> {:error, reason}
      false -> {:error, :descriptor_invalid}
    end
  end

  defp validate_static_descriptor(path, descriptor, config, context) do
    with :ok <- exact_keys(descriptor),
         :ok <- exact_value(descriptor, "schema", @descriptor_schema),
         {:ok, install_root} <- absolute_directory(descriptor["installRoot"]),
         :ok <- within(path, install_root),
         :ok <- directory_chain(Path.dirname(path)),
         :ok <- exact_value(descriptor, "epmdAddress", @loopback),
         {:ok, epmd_port} <- port(descriptor["epmdPort"]),
         {:ok, distribution_port} <- port(descriptor["distributionPort"]),
         :ok <- exact_epmd_config(epmd_port, distribution_port, context),
         {:ok, node_name} <- exact_node(descriptor["node"], context),
         :ok <- hex(descriptor["sourceCommit"], 40, :source_commit),
         :ok <- hex(descriptor["sourceTree"], 40, :source_tree),
         :ok <- positive_integer(descriptor["build"], :build),
         :ok <- hex(descriptor["packageSha256"], 64, :package_sha256),
         {:ok, executable} <- regular_path(descriptor["executable"], install_root),
         {:ok, cookie_file} <- cookie_path(descriptor["cookieFile"], install_root),
         {:ok, runtime_descriptor} <-
           runtime_descriptor_path(descriptor["runtimeDescriptor"], install_root),
         :ok <- base_dir_inside(config, install_root) do
      {:ok,
       %{
         install_root: install_root,
         source_commit: descriptor["sourceCommit"],
         source_tree: descriptor["sourceTree"],
         build: descriptor["build"],
         package_sha256: descriptor["packageSha256"],
         executable: executable,
         node: node_name,
         epmd_port: epmd_port,
         distribution_port: distribution_port,
         cookie_file: cookie_file,
         runtime_descriptor: runtime_descriptor
       }}
    end
  end

  defp exact_keys(descriptor) do
    if Enum.sort(Map.keys(descriptor)) == Enum.sort(@required_keys),
      do: :ok,
      else: {:error, :descriptor_keys}
  end

  defp exact_value(map, key, expected) do
    if map[key] == expected, do: :ok, else: {:error, String.to_atom("invalid_#{key}")}
  end

  defp absolute_directory(path) when is_binary(path) and path != "" do
    expanded = Path.expand(path)

    with true <- path == expanded or {:error, :install_root_not_canonical},
         :ok <- directory_chain(Path.dirname(expanded)),
         {:ok, stat} <- File.lstat(expanded),
         true <- stat.type == :directory or {:error, :install_root_not_directory} do
      {:ok, expanded}
    else
      {:error, reason} -> {:error, reason}
      false -> {:error, :install_root_invalid}
    end
  end

  defp absolute_directory(_), do: {:error, :install_root_invalid}

  defp regular_path(path, root) when is_binary(path) and path != "" do
    expanded = Path.expand(path)

    with :ok <- within(expanded, root),
         true <- path == expanded or {:error, :executable_not_canonical},
         :ok <- directory_chain(Path.dirname(expanded)),
         {:ok, stat} <- File.lstat(expanded),
         true <- stat.type == :regular or {:error, :executable_not_regular},
         true <- band(stat.mode, 0o111) != 0 or {:error, :executable_not_executable} do
      {:ok, expanded}
    else
      {:error, reason} -> {:error, reason}
      false -> {:error, :executable_invalid}
    end
  end

  defp regular_path(_, _), do: {:error, :executable_invalid}

  defp cookie_path(path, root) when is_binary(path) and path != "" do
    expanded = Path.expand(path)

    with :ok <- within(expanded, root),
         true <- path == expanded or {:error, :cookie_path_not_canonical},
         :ok <- directory_chain(Path.dirname(expanded)),
         {:ok, parent_stat} <- File.lstat(Path.dirname(expanded)),
         true <- parent_stat.type == :directory or {:error, :cookie_parent_not_directory},
         true <- permissions(parent_stat) == 0o700 or {:error, :cookie_parent_permissions} do
      {:ok, expanded}
    else
      {:error, reason} -> {:error, reason}
      false -> {:error, :cookie_path_invalid}
    end
  end

  defp cookie_path(_, _), do: {:error, :cookie_path_invalid}

  defp runtime_descriptor_path(path, root) when is_binary(path) and path != "" do
    expanded = Path.expand(path)

    with :ok <- within(expanded, root),
         true <- path == expanded or {:error, :runtime_descriptor_not_canonical},
         :ok <- directory_chain(Path.dirname(expanded)),
         {:ok, parent_stat} <- File.lstat(Path.dirname(expanded)),
         true <- parent_stat.type == :directory or {:error, :runtime_descriptor_parent} do
      case File.lstat(expanded) do
        {:error, :enoent} -> {:ok, expanded}
        {:ok, %{type: :regular}} -> {:ok, expanded}
        _ -> {:error, :runtime_descriptor_not_regular}
      end
    else
      {:error, reason} -> {:error, reason}
      false -> {:error, :runtime_descriptor_invalid}
    end
  end

  defp runtime_descriptor_path(_, _), do: {:error, :runtime_descriptor_invalid}

  defp read_cookie(path, root, descriptor_path) do
    with :ok <- within(path, root),
         {:ok, stat} <- File.lstat(path),
         {:ok, descriptor_stat} <- File.lstat(descriptor_path),
         true <- stat.type == :regular or {:error, :cookie_not_regular},
         true <- permissions(stat) == 0o600 or {:error, :cookie_permissions},
         true <- stat.uid == descriptor_stat.uid or {:error, :cookie_owner},
         true <- stat.size in @cookie_min..@cookie_max or {:error, :cookie_size},
         {:ok, bytes} <- File.read(path),
         true <- byte_size(bytes) == stat.size or {:error, :cookie_changed},
         true <- valid_cookie?(bytes) or {:error, :cookie_form} do
      {:ok, bytes}
    else
      {:error, reason} -> {:error, reason}
      false -> {:error, :cookie_invalid}
    end
  end

  defp valid_cookie?(bytes) do
    byte_size(bytes) in @cookie_min..@cookie_max and
      :binary.bin_to_list(bytes)
      |> Enum.all?(fn byte ->
        byte in ?A..?Z or byte in ?a..?z or byte in ?0..?9 or byte == ?_
      end)
  end

  defp install_cookie(bytes) do
    # Cookie atoms are bounded by the validated file and created once per VM.
    cookie = String.to_atom(bytes)

    case :erlang.set_cookie(cookie) do
      true -> :ok
      false -> {:error, :cookie_install_failed}
    end
  rescue
    _ -> {:error, :cookie_install_failed}
  end

  defp current_process(executable) do
    pid = System.pid()

    with {pid_int, ""} <- Integer.parse(pid),
         {:ok, actual_executable} <- current_executable(),
         true <- actual_executable == executable or {:error, :process_executable_mismatch},
         {:ok, command} <- ps_field(pid, "command"),
         {:ok, started} <- ps_field(pid, "lstart") do
      {:ok, %{pid: pid_int, command: command, start: started}}
    else
      {:error, reason} -> {:error, reason}
      _ -> {:error, :process_identity_invalid}
    end
  end

  defp current_executable do
    case File.read_link("/proc/self/exe") do
      {:ok, path} -> {:ok, Path.expand(path)}
      {:error, reason} -> {:error, {:process_executable_unavailable, reason}}
    end
  end

  defp ps_field(pid, field) do
    case System.cmd("ps", ["-ww", "-o", "#{field}=", "-p", pid],
           env: [{"LC_ALL", "C"}],
           stderr_to_stdout: false
         ) do
      {value, 0} ->
        case String.trim(value) do
          "" -> {:error, :process_field_empty}
          trimmed -> {:ok, trimmed}
        end

      _ ->
        {:error, :process_field_unavailable}
    end
  end

  defp proof(static, process) do
    %{
      install_root: static.install_root,
      source_commit: static.source_commit,
      source_tree: static.source_tree,
      build: static.build,
      package_sha256: static.package_sha256,
      executable: static.executable,
      owned_pid: process.pid,
      owned_command: process.command,
      owned_start: process.start,
      node: static.node,
      epmd_port: static.epmd_port,
      distribution_port: static.distribution_port
    }
  end

  defp write_runtime_descriptor(path, proof) do
    bytes = JSON.encode!(runtime_descriptor(proof))
    temporary = path <> ".tmp-#{proof.owned_pid}-#{System.unique_integer([:positive])}"

    try do
      with :ok <- File.write(temporary, bytes, [:exclusive]),
           :ok <- File.chmod(temporary, 0o600),
           :ok <- File.rename(temporary, path),
           {:ok, written} <- File.read(path),
           true <- written == bytes or {:error, :runtime_descriptor_readback} do
        :ok
      else
        {:error, reason} -> {:error, {:runtime_descriptor_write, reason}}
        false -> {:error, :runtime_descriptor_readback}
      end
    after
      case File.lstat(temporary) do
        {:ok, %{type: :regular}} -> File.rm(temporary)
        _ -> :ok
      end
    end
  end

  defp runtime_descriptor(proof) do
    %{
      schema: @runtime_schema,
      installRoot: proof.install_root,
      sourceCommit: proof.source_commit,
      sourceTree: proof.source_tree,
      build: proof.build,
      packageSha256: proof.package_sha256,
      executable: proof.executable,
      ownedPid: proof.owned_pid,
      ownedCommand: proof.owned_command,
      ownedStart: proof.owned_start,
      node: Atom.to_string(proof.node),
      epmdAddress: @loopback,
      epmdPort: proof.epmd_port,
      distributionPort: proof.distribution_port
    }
  end

  defp validate_process_unchanged(proof) do
    with {:ok, current} <- current_process(proof.executable),
         true <- current.pid == proof.owned_pid or {:error, :process_pid_changed},
         true <- current.command == proof.owned_command or {:error, :process_command_changed},
         true <- current.start == proof.owned_start or {:error, :process_start_changed},
         true <- node() == proof.node or {:error, :process_node_changed} do
      :ok
    else
      {:error, reason} -> {:error, reason}
      false -> {:error, :process_identity_changed}
    end
  end

  defp ready_carrier(proof) do
    case :tightbeam_guarded_tcp_dist.ready(proof) do
      :ok -> :ok
      {:error, reason} -> {:error, {:carrier_refused, reason}}
      other -> {:error, {:carrier_invalid_reply, other}}
    end
  end

  defp exact_epmd_config(epmd_port, distribution_port, context) do
    expected_epmd_port = Integer.to_string(epmd_port)

    case {
      context.interface,
      context.distribution_min,
      context.distribution_max,
      context.epmd_module,
      context.epmd_address,
      context.epmd_port
    } do
      {{127, 0, 0, 1}, ^distribution_port, ^distribution_port, :erl_epmd, @loopback,
       ^expected_epmd_port} ->
        :ok

      _ ->
        {:error, :epmd_config_mismatch}
    end
  end

  defp exact_node(name, context) when is_binary(name) do
    if Atom.to_string(context.node) == name and String.ends_with?(name, "@127.0.0.1"),
      do: {:ok, context.node},
      else: {:error, :node_mismatch}
  end

  defp exact_node(_, _), do: {:error, :node_mismatch}

  defp runtime_context do
    %{
      node: node(),
      interface: Application.get_env(:kernel, :inet_dist_use_interface),
      distribution_min: Application.get_env(:kernel, :inet_dist_listen_min),
      distribution_max: Application.get_env(:kernel, :inet_dist_listen_max),
      epmd_module: :net_kernel.epmd_module(),
      epmd_address: System.get_env("ERL_EPMD_ADDRESS"),
      epmd_port: System.get_env("ERL_EPMD_PORT")
    }
  end

  defp port(value) when is_integer(value) and value > 0 and value < 65_536, do: {:ok, value}
  defp port(_), do: {:error, :invalid_epmd_port}

  defp positive_integer(value, _name) when is_integer(value) and value > 0, do: :ok
  defp positive_integer(_value, name), do: {:error, {:invalid_positive_integer, name}}

  defp hex(value, length, _name)
       when is_binary(value) and byte_size(value) == length do
    if String.match?(value, ~r/\A[0-9a-f]+\z/), do: :ok, else: {:error, :invalid_hex}
  end

  defp hex(_value, _length, name), do: {:error, {:invalid_hex, name}}

  defp base_dir_inside(config, root) do
    case Map.fetch(config, :base_dir) do
      {:ok, path} when is_binary(path) -> within(Path.expand(path), root)
      _ -> {:error, :base_dir_missing}
    end
  end

  defp within(path, root) do
    relative = Path.relative_to(path, root)

    if relative != ".." and not String.starts_with?(relative, "../") and
         Path.type(relative) == :relative,
       do: :ok,
       else: {:error, :path_outside_install}
  end

  defp permissions(stat), do: band(stat.mode, 0o777)

  defp directory_chain("/"), do: :ok

  defp directory_chain(path) do
    with :ok <- directory_chain(Path.dirname(path)),
         {:ok, %{type: :directory}} <- File.lstat(path) do
      :ok
    else
      _ -> {:error, :symlinked_or_invalid_ancestor}
    end
  end

  defp message(reason) do
    "guarded loopback distribution refused: #{inspect(reason)}"
  end
end
