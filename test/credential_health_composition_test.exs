defmodule Tightbeam.CredentialHealthCompositionTest do
  @moduledoc """
  Pins where the gateway derives its credential-health instance. 0.1.16 derived it
  once, while `Tightbeam.Gateway` composed its children, so a listener restart kept
  the boot value. The router deps in the composed listener child must therefore
  already carry the instance, and a restarted listener must report it unchanged.

  The fixture follows `Tightbeam.ModelSelectionRingDownTest`: an admitted guarded
  base, a published identity and fixture harness binaries, then the gateway's
  composition, both standalone (`Gateway.children/1`) and as production boots it.
  """
  use Tightbeam.TestCase, async: false

  alias Tightbeam.{Archetypes, ConnRegistry, DB, Devices, Gateway, Identity, Model, Schema}

  @host "testhost"

  defmodule LaneDoorbell do
    @moduledoc false
    use GenServer

    def start_link(parent),
      do: GenServer.start_link(__MODULE__, parent, name: Tightbeam.LaneManager)

    @impl true
    def init(parent), do: {:ok, parent}

    @impl true
    def handle_call({:register_lane, session_key}, _from, parent) do
      {:ok, _} = Registry.register(Tightbeam.LaneRegistry, session_key, nil)
      {:reply, :ok, parent}
    end

    def handle_call({:at_turn_boundary, fun}, _from, parent),
      do: {:reply, {:ok, fun.()}, parent}

    def handle_call(_message, _from, parent), do: {:reply, :ok, parent}
  end

  defmodule CatalogStub do
    @moduledoc false
    use GenServer

    def start_link(entries), do: GenServer.start_link(__MODULE__, entries)

    @impl true
    def init(entries), do: {:ok, entries}

    @impl true
    def handle_call({:get, {host, harness}}, _from, entries),
      do: {:reply, {Map.get(entries, {host, harness}, []), :fresh}, entries}

    def handle_call(:get, _from, entries), do: {:reply, entries, entries}
  end

  setup do
    scratch =
      Path.join(
        System.tmp_dir!(),
        "tightbeam-credential-health-composition-#{System.unique_integer([:positive])}"
      )

    on_exit(fn -> File.rm_rf!(scratch) end)
    runtime = Tightbeam.GuardRuntimeFixture.prepare!(scratch, "credential_health_unused.exs")
    base = runtime.base
    # Production's cwd is the process cwd, not the base dir; keep them apart.
    cwd = Path.join(scratch, "work")
    File.mkdir_p!(cwd)
    db_name = :"credential_health_composition_db_#{System.unique_integer([:positive])}"

    db =
      start_supervised!(
        {DB,
         path: Path.join(base, "state.db"),
         payload_root: runtime.payload,
         name: db_name,
         guard_inputs: []},
        id: db_name
      )

    :ok = DB.assert_base_admitted!(db, base)
    :initialized = Identity.init!(base)
    write_archetype!(base)
    publish_identity!(base)
    :ok = Schema.ensure_all(db)
    _ = Archetypes.load!(base)
    Devices.add_user(db, "composition-owner", false)
    write_fixture_binaries!(base)

    {:ok, catalog} =
      CatalogStub.start_link(%{
        {@host, "fixture"} => [
          %{
            family: "synthetic-first",
            context: nil,
            efforts: ["low"],
            provider: :fixture_provider
          }
        ]
      })

    Application.put_env(:tightbeam, :base_dir, base)
    Application.put_env(:tightbeam, :autostart, false)
    Application.put_env(:tightbeam, :local_host_name, @host)
    Application.put_env(:tightbeam, :loopback_only, true)

    start_supervised!({ConnRegistry, name: ConnRegistry}, id: :credential_health_registry)

    start_supervised!({Registry, keys: :unique, name: Tightbeam.LaneRegistry},
      id: :credential_health_lane_registry
    )

    start_supervised!({Task.Supervisor, name: Tightbeam.TurnTaskSupervisor},
      id: :credential_health_turn_tasks
    )

    start_supervised!({LaneDoorbell, self()}, id: :credential_health_lane)

    config = %{
      base_dir: base,
      cwd: cwd,
      db: db,
      port: 0,
      default_harness: :fixture,
      default_model: Model.new("synthetic-first", effort: "low"),
      max_live_sessions_per_user: 50,
      wake_tick_ms: 1_000,
      onboarding_lease_ms: 1_800_000,
      model_catalog: catalog,
      credential_status: fn _provider, _machine -> :onboarded end,
      patch_adapter: fn _harness, _path -> :ok end
    }

    %{base: base, config: config}
  end

  test "standalone composition carries the boot instance and keeps it across a restart",
       ctx do
    ctx.config |> Gateway.children() |> assert_boot_instance_kept(ctx)
  end

  # The production boot path: `Tightbeam.Boot` prepares the store and law, then
  # `Tightbeam.Application` composes the runtime through `runtime_after_preflight/2`.
  test "the production composition carries the boot instance and keeps it across a restart",
       ctx do
    :ok = Gateway.prepare_store_and_law!(ctx.config)
    {children, _bind_owner} = Gateway.runtime_after_preflight(ctx.config)
    assert_boot_instance_kept(children, ctx)
  end

  # After the host is renamed and the base dir's path turned into a symlink loop, a
  # restarted listener must neither report new values nor derive again (any
  # derivation would now raise "excessive path links"): it keeps the boot instance.
  defp assert_boot_instance_kept(children, ctx) do
    listener = listener_child!(children)
    %{start: {Tightbeam.ListenerLifecycle, :start_listener, [opts, _owner]}} = listener
    {Tightbeam.Wire.Router, deps} = Keyword.fetch!(opts, :plug)

    canonical = Tightbeam.LiveBaseAdmission.canonical!(ctx.base)

    boot_instance = %{
      "id" =>
        :crypto.hash(:sha256, "tightbeam-instance-v1\n" <> canonical)
        |> Base.encode16(case: :lower),
      "host" => @host
    }

    assert Map.get(deps, :credential_health_instance) == boot_instance

    supervisor =
      start_supervised!(%{
        id: :credential_health_listener_supervisor,
        start: {Supervisor, :start_link, [[listener], [strategy: :one_for_one]]},
        type: :supervisor
      })

    [{_, first, _, _}] = Supervisor.which_children(supervisor)
    assert health(first, deps.cli_token) == boot_instance

    Application.put_env(:tightbeam, :local_host_name, "renamed-after-boot")
    File.rename!(canonical, canonical <> "-moved")
    File.ln_s!(canonical, canonical)
    monitor = Process.monitor(first)
    Process.exit(first, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^first, :killed}, 5_000

    second = restarted!(supervisor, first)
    assert health(second, deps.cli_token) == boot_instance
  end

  defp listener_child!(children) do
    case Enum.filter(
           children,
           &match?(%{start: {Tightbeam.ListenerLifecycle, :start_listener, _}}, &1)
         ) do
      [listener] -> listener
      other -> flunk("expected one composed listener, got #{length(other)}")
    end
  end

  defp restarted!(supervisor, old, attempts \\ 100) do
    case Supervisor.which_children(supervisor) do
      [{_, pid, _, _}] when is_pid(pid) and pid != old ->
        pid

      _ when attempts > 0 ->
        Process.sleep(20)
        restarted!(supervisor, old, attempts - 1)

      children ->
        flunk("listener was not restarted: #{inspect(children)}")
    end
  end

  defp health(listener, token) do
    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(listener)
    {:ok, _apps} = Application.ensure_all_started(:inets)

    {:ok, {{_, 200, _}, _headers, body}} =
      :httpc.request(
        :get,
        {~c"http://127.0.0.1:#{port}/agent/credential-health",
         [{~c"authorization", String.to_charlist("Bearer " <> token)}]},
        [],
        body_format: :binary
      )

    %{"result" => "ok", "instance" => instance} = JSON.decode!(body)
    instance
  end

  defp write_archetype!(base) do
    File.write!(Path.join([base, "identity", "archetypes", "credential-health.toml"]), """
    name = "credential-health"
    where = ["#{@host}"]

    [[model_preferences]]
    model = "synthetic-first"
    effort = "low"
    """)
  end

  defp publish_identity!(base) do
    identity = Path.join(base, "identity")
    git!(identity, ["add", "-A"])
    git!(identity, ["commit", "-m", "test: credential-health composition"])
    candidate = git!(identity, ["rev-parse", "main"])
    expected_prior = git!(identity, ["rev-parse", "tightbeam/live"])

    {:ok, _revision} =
      Identity.publish_live!(base, %{
        expected_prior: expected_prior,
        candidate_revision: candidate,
        tree_fingerprint: String.duplicate("0", 64)
      })

    :ok
  end

  defp write_fixture_binaries!(base) do
    bin = Path.join(base, "bin")
    File.mkdir_p!(bin)

    for name <- ["claude", "codex", "cursor", "pi", "fixture"] do
      path = Path.join(bin, name)
      File.write!(path, "#!/bin/sh\necho fixture-only\n")
      File.chmod!(path, 0o755)
    end

    for {harness, credential, adapter} <- [
          {:fixture, "fixture.json", "fixture-acp"},
          {:codex, "auth.json", "codex-acp"}
        ] do
      home = Tightbeam.Homes.home_path(base, @host, harness)
      File.mkdir_p!(home)
      File.write!(Path.join(home, credential), "synthetic-credential")

      adapter_path = Path.join([base, "adapters", "node_modules", ".bin", adapter])
      File.mkdir_p!(Path.dirname(adapter_path))
      File.write!(adapter_path, "#!/bin/sh\n")
      File.chmod!(adapter_path, 0o755)
    end
  end

  defp git!(dir, args) do
    env = [
      {"GIT_AUTHOR_NAME", "credential-health-test"},
      {"GIT_AUTHOR_EMAIL", "credential-health-test@tightbeam.invalid"},
      {"GIT_COMMITTER_NAME", "credential-health-test"},
      {"GIT_COMMITTER_EMAIL", "credential-health-test@tightbeam.invalid"}
    ]

    case System.cmd("git", args, cd: dir, env: env, stderr_to_stdout: true) do
      {output, 0} -> String.trim_trailing(output)
      {output, status} -> raise "git failed #{status}: #{output}"
    end
  end
end
