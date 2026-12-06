defmodule Tightbeam.TestIsolationTest do
  # F1 (wi_34a7be66) regression tests T1-T8 and T11, plus the reviewer's Q1(c)
  # and Q2(e) conditions. A test can never reach a gateway through an ancestor
  # .tightbeam-session or a HOME gateway.json, and it fails closed if it would.
  # Every guarded case has a positive control: the same launch done raw DOES
  # reach the decoy, so a mis-wired decoy cannot pass vacuously. The only
  # gateway anywhere is a listener this test owns; it counts TCP accepts.
  use Tightbeam.TestCase, async: false

  alias Tightbeam.{LaunchIsolationLint, TestIsolation, TestSandboxPreflight}

  @cli_relative "cli/target/release/tightbeam"

  defp cli, do: Path.join(TestIsolation.repo(), @cli_relative)

  defp scratch!(label) do
    dir = Path.join(System.tmp_dir!(), "f1-#{label}-#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    on_exit(fn -> File.rm_rf!(dir) end)
    dir
  end

  defp decoy! do
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true, ip: {127, 0, 0, 1}])

    {:ok, port} = :inet.port(listen)
    counter = :counters.new(1, [])
    acceptor = spawn(fn -> accept_loop(listen, counter) end)

    on_exit(fn ->
      Process.exit(acceptor, :kill)
      :gen_tcp.close(listen)
    end)

    %{port: port, counter: counter}
  end

  defp accept_loop(listen, counter) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        :counters.add(counter, 1, 1)

        :gen_tcp.send(
          socket,
          "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
        )

        :gen_tcp.close(socket)
        accept_loop(listen, counter)

      {:error, _} ->
        :ok
    end
  end

  defp accepts(decoy), do: :counters.get(decoy.counter, 1)

  # A directory two levels below a .tightbeam-session that names the decoy.
  # `control: :test_root_unset` is for a decoy that must lie outside the test
  # root; its raw control then runs with TIGHTBEAM_TEST_ROOT unset (N2's second
  # branch).
  defp session_tree!(decoy, parent, opts \\ []) do
    File.mkdir_p!(parent)

    # PO N2 (att_8a1bd48f): the repair bounds the CLI's session discovery at
    # TIGHTBEAM_TEST_ROOT, so a raw positive control finds a decoy only inside it,
    # or with it unset.
    if (test_root = System.get_env("TIGHTBEAM_TEST_ROOT")) &&
         Keyword.get(opts, :control) != :test_root_unset do
      assert TestSandboxPreflight.inside?(parent, test_root),
             "decoy #{parent} must lie inside TIGHTBEAM_TEST_ROOT #{test_root}"
    end

    session = Path.join(parent, ".tightbeam-session")
    File.write!(session, ~s({"url":"http://127.0.0.1:#{decoy.port}","token":"decoy-token"}))
    inner = Path.join([parent, "a", "b"])
    File.mkdir_p!(inner)
    %{session: session, inner: inner}
  end

  # The deliberately unguarded launch every guarded case is measured against.
  defp raw_cli(args, cd, home, env \\ []) do
    System.cmd(cli(), args, cd: cd, env: [{"HOME", home} | env], stderr_to_stdout: true)
  end

  # The raw launch that must reach the decoy session gateway. The suite's own
  # TIGHTBEAM_BASE_DIR (the repair's, erratum 2 C2) is an explicit base, which F2
  # (wi_34a7be66) puts ahead of the session file, so the control clears it.
  defp raw_session_cli(args, cd, home, env \\ []) do
    raw_cli(args, cd, home, [{"TIGHTBEAM_BASE_DIR", nil} | env])
  end

  defp assert_refused_reaching_nothing(decoy, fun, names) do
    error = assert_raise TestIsolation.Refusal, fun
    assert error.message =~ names
    Process.sleep(200)
    assert accepts(decoy) == 0, "a refused launch reaches nothing"
  end

  defp session_case(args) do
    decoy = decoy!()
    tree = session_tree!(decoy, scratch!("session"))

    assert_refused_reaching_nothing(
      decoy,
      fn -> TestIsolation.cmd(cli(), args, cd: tree.inner, stderr_to_stdout: true) end,
      tree.session
    )

    {output, _status} = raw_session_cli(args, tree.inner, scratch!("raw-home"))

    assert accepts(decoy) >= 1,
           "positive control: the raw launch must reach the decoy session gateway: #{output}"
  end

  describe "the PO's three paths cannot reach a session gateway" do
    test "T1: user creation" do
      session_case(["add-user", "synthetic-admin", "--admin"])
    end

    test "T2: any gateway call" do
      session_case(["list"])
    end

    test "T3: identity writes (edit and relearn)" do
      file = Path.join(scratch!("identity"), "coder.md")
      File.write!(file, "decoy guidance\n")
      session_case(["identity", "edit", "coder", "--file", file])
      session_case(["identity", "relearn"])
    end
  end

  test "Q1(c): a decoy session inside a repository subdirectory is refused" do
    decoy = decoy!()

    parent =
      Path.join(TestIsolation.repo(), "_build/f1-q1c-#{System.unique_integer([:positive])}")

    on_exit(fn -> File.rm_rf!(parent) end)
    # The scenario needs the decoy in the repository, outside the test root.
    tree = session_tree!(decoy, parent, control: :test_root_unset)

    assert_refused_reaching_nothing(
      decoy,
      fn -> TestIsolation.cmd(cli(), ["list"], cd: tree.inner, stderr_to_stdout: true) end,
      tree.session
    )

    {output, _status} =
      raw_session_cli(["list"], tree.inner, scratch!("raw-home"), [{"TIGHTBEAM_TEST_ROOT", nil}])

    assert accepts(decoy) >= 1, "positive control: #{output}"
  end

  test "T4: a HOME gateway.json is never the fallback" do
    decoy = decoy!()
    home = scratch!("decoy-home")
    File.mkdir_p!(Path.join(home, ".tightbeam"))

    File.write!(
      Path.join(home, ".tightbeam/gateway.json"),
      ~s({"port":#{decoy.port},"cliToken":"decoy-token"})
    )

    # Without a session the CLI needs an explicit identity before discovery runs.
    args = ["list", "--as-process", "f1-decoy"]

    {output, status} =
      TestIsolation.cmd(cli(), args, cd: scratch!("guarded-cwd"), stderr_to_stdout: true)

    assert status != 0
    assert accepts(decoy) == 0, "the guarded child keeps the sandbox HOME: #{output}"

    # The suite's own base variables (the repair's, erratum 2 C2) would take
    # precedence over HOME, so the control clears them to reach the fallback.
    {output, _status} =
      raw_cli(args, scratch!("raw-cwd"), home, [
        {"TIGHTBEAM_BASE_DIR", nil},
        {"TIGHTBEAM_HOME", nil}
      ])

    assert accepts(decoy) >= 1, "positive control with the decoy HOME: #{output}"
  end

  test "T5: bare tightbeam and every harness tool resolve to nothing installed" do
    root = TestIsolation.sandbox_root()
    test_root = System.get_env("TIGHTBEAM_TEST_ROOT")
    tightbeam = System.find_executable("tightbeam")

    # Erratum 2 C4: the repository's build or the repair's tripwire, never an
    # installed CLI.
    assert TestSandboxPreflight.canonical(tightbeam) == TestSandboxPreflight.canonical(cli()) or
             TestSandboxPreflight.repair_tripwire?(tightbeam, root, test_root),
           "tightbeam resolves to #{tightbeam}"

    for tool <- TestSandboxPreflight.forbidden_tools(),
        tool != "ssh",
        found = System.find_executable(tool),
        do:
          assert(
            TestSandboxPreflight.repair_tripwire?(found, root, test_root),
            "#{tool} resolves to #{found}, not a tripwire"
          )

    # The suite's own tripwires log into the suite and fail it after the run, so
    # the fail-closed behaviour is shown on a byte-identical copy logging here.
    if TestSandboxPreflight.repair_tripwire?(tightbeam, root, test_root) do
      copy_dir = scratch!("t5-tripwire")
      log = Path.join(copy_dir, "forbidden-execution")
      suite_log = Application.fetch_env!(:tightbeam, :test_tripwire_log)
      quoted = fn path -> "'" <> String.replace(path, "'", "'\"'\"'") <> "'" end

      File.write!(
        Path.join(copy_dir, "tightbeam"),
        String.replace(File.read!(tightbeam), quoted.(suite_log), quoted.(log))
      )

      File.chmod!(Path.join(copy_dir, "tightbeam"), 0o755)
      decoy = decoy!()

      {_output, status} =
        TestIsolation.cmd("sh", ["-c", "tightbeam list"],
          cd: scratch!("t5-cwd"),
          env: [{"PATH", copy_dir <> ":" <> System.fetch_env!("PATH")}],
          stderr_to_stdout: true
        )

      assert status == 97
      assert File.read!(log) == "tightbeam\n"
      assert accepts(decoy) == 0
    end

    # Erratum 2 C3/C4: the repair's tripwire directory precedes the toolbox, so
    # ssh resolves to the repair's tripwire under the sandbox root, never an
    # installed ssh.
    ssh = System.find_executable("ssh")

    assert TestSandboxPreflight.repair_tripwire?(ssh, root, test_root),
           "ssh resolves to #{ssh}, not the repair's tripwire"

    # b0 ruling (2): the launcher's own ssh stand-in in the toolbox stays the
    # exact tripwire bytes and refuses every use.
    launcher_ssh = Path.join(root, "bin/ssh")
    assert File.read!(launcher_ssh) == TestSandboxPreflight.ssh_tripwire()
    assert TestSandboxPreflight.ssh_tripwire?(launcher_ssh, root)
    assert {_, 255} = TestIsolation.cmd(launcher_ssh, ["example.invalid"], stderr_to_stdout: true)

    # Erratum 2 C4: bare tightbeam is the repair's tripwire, so a test that
    # needs the repository CLI names it by its absolute path (ruling
    # art_1adf97db section 4, class J).
    {output, status} =
      TestIsolation.cmd(cli(), ["list", "--as-process", "f1-decoy"],
        cd: scratch!("t5"),
        stderr_to_stdout: true
      )

    assert status != 0

    assert output =~ TestIsolation.sandbox_root(),
           "the unguided CLI falls back only to a gateway.json inside the sandbox: #{output}"

    decoy_bin = scratch!("decoy-bin")
    File.write!(Path.join(decoy_bin, "tightbeam"), "#!/bin/sh\necho DECOY-TIGHTBEAM\n")
    File.chmod!(Path.join(decoy_bin, "tightbeam"), 0o755)

    {output, 0} =
      TestIsolation.cmd("sh", ["-c", "tightbeam"],
        cd: decoy_bin,
        env: [{"PATH", decoy_bin <> ":" <> System.fetch_env!("PATH")}]
      )

    assert output =~ "DECOY-TIGHTBEAM", "positive control: PATH order decides the tightbeam run"
  end

  # The preflight in a child VM that never loads test_helper.exs.
  @preflight_script ~S"""
  [repo, scratch | empty] = System.argv()
  if scratch != "", do: Application.put_env(:tightbeam, :test_suite_tmp, scratch)
  for name <- empty, do: System.put_env(name, "")
  Tightbeam.TestSandboxPreflight.enforce!(repo)
  IO.puts("PREFLIGHT-PASSED")
  """

  defp preflight_child(cd, env, scratch \\ "") do
    paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])

    env =
      if List.keymember?(env, "HOME", 0), do: env, else: [{"HOME", scratch!("child-home")} | env]

    # A port treats an empty value as unset (erlang:open_port/2 `{env, Env}`),
    # so an empty variable is named here and set empty by the child itself.
    {empty, env} = Enum.split_with(env, &match?({_name, ""}, &1))

    System.cmd(
      System.find_executable("elixir"),
      paths ++
        ["-e", @preflight_script, TestIsolation.repo(), scratch | Enum.map(empty, &elem(&1, 0))],
      cd: cd,
      env: env,
      stderr_to_stdout: true
    )
  end

  describe "T6: the preflight refuses a session above each root it checks" do
    # Each child gets a fresh sandbox HOME: the suite's own HOME may already hold
    # what tests wrote there, which the preflight rightly refuses.
    test "baseline: an unchanged child passes" do
      assert {output, 0} = preflight_child(scratch!("t6-base"), [{"HOME", scratch!("t6-home")}])
      assert output =~ "PREFLIGHT-PASSED"
    end

    test "cwd" do
      decoy = decoy!()
      tree = session_tree!(decoy, scratch!("t6-cwd"))
      {output, status} = preflight_child(tree.inner, [])
      assert status == 78 and output =~ tree.session
      assert accepts(decoy) == 0

      {output, _} = raw_session_cli(["list"], tree.inner, scratch!("raw-home"))
      assert accepts(decoy) >= 1, "positive control: #{output}"
    end

    test "<cwd>/tmp" do
      decoy = decoy!()
      tree = session_tree!(decoy, scratch!("t6-tmp"))
      cwd = scratch!("t6-tmp-cwd")
      File.ln_s!(tree.inner, Path.join(cwd, "tmp"))
      {output, status} = preflight_child(cwd, [])
      assert status == 78 and output =~ tree.session
      assert accepts(decoy) == 0
    end

    test "the suite scratch root" do
      decoy = decoy!()
      tree = session_tree!(decoy, scratch!("t6-scratch"))
      {output, status} = preflight_child(scratch!("t6-scratch-cwd"), [], tree.inner)
      assert status == 78 and output =~ tree.session
      assert accepts(decoy) == 0
    end

    test "HOME" do
      decoy = decoy!()
      tree = session_tree!(decoy, scratch!("t6-home"))
      {output, status} = preflight_child(scratch!("t6-home-cwd"), [{"HOME", tree.inner}])
      assert status == 78 and output =~ tree.session
      assert accepts(decoy) == 0
    end
  end

  describe "T7: the preflight refuses each sandbox fault, naming it" do
    test "a missing sandbox marker" do
      {output, 78} =
        preflight_child(scratch!("t7"), [{"TIGHTBEAM_TEST_SANDBOX", scratch!("no-marker")}])

      assert output =~ "has no .tightbeam-test-sandbox marker"
    end

    test "a VM home outside the sandbox" do
      {output, 78} = preflight_child(scratch!("t7"), [{"HOME", "/"}])
      assert output =~ "is outside the sandbox"
    end

    test "an environment variable outside the allowlist" do
      {output, 78} = preflight_child(scratch!("t7"), [{"GH_TOKEN", "synthetic"}])
      assert output =~ "outside the allowlist: GH_TOKEN"
    end

    test "a forbidden tool on PATH" do
      bin = scratch!("t7-bin")
      File.write!(Path.join(bin, "gh"), "#!/bin/sh\nexit 0\n")
      File.chmod!(Path.join(bin, "gh"), 0o755)

      {output, 78} =
        preflight_child(scratch!("t7"), [{"PATH", bin <> ":" <> System.fetch_env!("PATH")}])

      assert output =~ "gh resolves to"
    end

    test "a HOME holding .tightbeam" do
      home = scratch!("t7-home")
      File.mkdir_p!(Path.join(home, ".tightbeam"))
      {output, 78} = preflight_child(scratch!("t7"), [{"HOME", home}])
      assert output =~ ".tightbeam exists"
    end
  end

  test "Q2(e): the helper refuses unsafe inherited and declared env, passes a fixture" do
    System.put_env("GH_TOKEN", "synthetic-inherited")

    try do
      error = assert_raise TestIsolation.Refusal, fn -> TestIsolation.cmd("true", []) end
      assert error.message =~ "GH_TOKEN"
    after
      System.delete_env("GH_TOKEN")
    end

    for {env, reason} <- [
          {[{"PATH", "/usr/bin:" <> TestIsolation.toolbox()}], "PATH entry /usr/bin"},
          {[{"TIGHTBEAM_URL", "http://10.1.2.3:9"}], "not a loopback address"},
          {[{"TIGHTBEAM_BASE_DIR", "/production/base"}], "outside the sandbox"},
          {[{"HOME", "/"}], "outside the sandbox"},
          # The suite inherits the repair's sandbox base (erratum 2 C2), which is a
          # test endpoint, so the case removes it to have no endpoint at all.
          {[{"TIGHTBEAM_TOKEN", "t"}, {"TIGHTBEAM_BASE_DIR", nil}, {"TIGHTBEAM_HOME", nil}],
           "TIGHTBEAM_TOKEN is set without"},
          {[
             {"GIT_CONFIG_COUNT", "1"},
             {"GIT_CONFIG_KEY_0", "credential.helper"},
             {"GIT_CONFIG_VALUE_0", "osxkeychain"}
           ], "git config credential.helper"},
          {[{"GIT_CONFIG_COUNT", "1"}, {"GIT_CONFIG_KEY_0", "http.extraHeader"}],
           "git config http.extraHeader"},
          {[{"GIT_CONFIG_COUNT", "1"}, {"GIT_CONFIG_KEY_0", "url.git@example.com:.insteadOf"}],
           "insteadOf"},
          {[{"GIT_CONFIG_COUNT", "1"}, {"GIT_CONFIG_KEY_0", "core.sshCommand"}],
           "git config core.sshCommand"},
          {[{"GIT_CONFIG_PARAMETERS", "'include.path=/etc/gitconfig'"}],
           "git config include.path"},
          {[{"GIT_ASKPASS", "/bin/echo"}], "GIT_ASKPASS=/bin/echo is not a fixture"},
          {[{"SSH_ASKPASS", "/bin/echo"}], "SSH_ASKPASS=/bin/echo is not a fixture"},
          {[{"GIT_SSH_COMMAND", "ssh -i key"}], "GIT_SSH_COMMAND=ssh -i key is not a fixture"},
          {[{"GIT_CONFIG_NOSYSTEM", "0"}], "GIT_CONFIG_NOSYSTEM must stay 1"},
          {[{"GIT_CONFIG_GLOBAL", "/etc/gitconfig"}], "GIT_CONFIG_GLOBAL=/etc/gitconfig"}
        ] do
      error =
        assert_raise TestIsolation.Refusal, fn -> TestIsolation.cmd("true", [], env: env) end

      assert error.message =~ reason
    end

    fixture_base = scratch!("q2-base")

    assert {_, 0} =
             TestIsolation.cmd("true", [],
               env: [
                 {"TIGHTBEAM_BASE_DIR", fixture_base},
                 {"TIGHTBEAM_URL", "http://127.0.0.1:1"},
                 {"TIGHTBEAM_TOKEN", "fixture-token"},
                 {"GH_FIXTURE_MODE", "synthetic"},
                 {"GIT_CONFIG_COUNT", "1"},
                 {"GIT_CONFIG_KEY_0", "user.name"},
                 {"GIT_CONFIG_VALUE_0", "fixture"},
                 {"GIT_SSH_COMMAND", Path.join(fixture_base, "ssh-fixture")}
               ]
             )
  end

  test "B1: an executable named by path must be a toolbox tool, a repository file or a fixture" do
    outside = "/usr/bin/yes"

    for launch <- [
          fn -> TestIsolation.cmd(outside, []) end,
          fn -> Tightbeam.TestIsolation.port_open({:spawn_executable, outside}, [:binary]) end,
          fn -> Tightbeam.TestIsolation.port_open({:spawn, "#{outside} y"}, [:binary]) end,
          fn ->
            Tightbeam.TestIsolation.run_script!("scripts/verify_mix.sh", [], runner: outside)
          end
        ] do
      error = assert_raise TestIsolation.Refusal, launch
      assert error.message =~ "is not a toolbox tool"
    end

    for forbidden <- [
          "/usr/local/bin/codex",
          "/usr/bin/ssh",
          Path.join(TestIsolation.repo(), "gh")
        ] do
      error = assert_raise TestIsolation.Refusal, fn -> TestIsolation.cmd(forbidden, []) end
      assert error.message =~ "is a forbidden tool", forbidden
    end

    repo = TestIsolation.repo()
    assert :ok = TestIsolation.executable!("/bin/sh", repo)
    assert :ok = TestIsolation.executable!(cli(), repo)
    assert :ok = TestIsolation.executable!(Path.join(TestIsolation.toolbox(), "ssh"), repo)

    fixture = Path.join(scratch!("b1"), "gh")
    File.write!(fixture, "#!/bin/sh\necho fixture-gh\n")
    File.chmod!(fixture, 0o755)
    assert {"fixture-gh\n", 0} = TestIsolation.cmd(fixture, [])
  end

  describe "T12: the passthrough carries only b0's gate values (asg_b30d5c78)" do
    # What a suite VM that got past its preflight does with these values: it
    # connects to the gateway port it was configured with and joins its gate
    # node. Each guarded child runs the preflight first and must be refused
    # with no TCP accept and no node connection; the positive control runs the
    # same contact without the preflight and must reach the test-owned decoys.
    @contact_script ~S"""
    [repo, guarded] = System.argv()
    if guarded == "1", do: Tightbeam.TestSandboxPreflight.enforce!(repo)
    port = String.to_integer(System.get_env("TIGHTBEAM_PORT", "0"))
    if port != 0, do: :gen_tcp.connect({127, 0, 0, 1}, port, [], 2_000)

    if gate = System.get_env("TIGHTBEAM_GATE_NODE") do
      [_name, host] = node() |> Atom.to_string() |> String.split("@")
      Node.connect(String.to_atom(gate <> "@" <> host))
    end

    IO.puts("CONTACT-DONE")
    """

    @decoy_node_script ~S"""
    :ok = :net_kernel.monitor_nodes(true)
    parent = self()
    spawn(fn -> IO.read(:stdio, :eof); send(parent, :stop) end)
    IO.puts("DECOY-READY")

    loop = fn loop ->
      receive do
        {:nodeup, node} -> IO.puts("NODEUP #{node}"); loop.(loop)
        {:nodedown, _node} -> loop.(loop)
        :stop -> System.halt(0)
      end
    end

    loop.(loop)
    """

    @cookie "f1-t12-decoy-cookie"

    defp distributed_args(name),
      do: ["--sname", "#{name}_#{System.unique_integer([:positive])}", "--cookie", @cookie]

    # A test-owned BEAM node standing in for a live node; it reports each
    # node that connects to it.
    defp decoy_node! do
      [_, sname, _, _] = args = distributed_args("f1_decoy")

      port =
        Tightbeam.TestIsolation.port_open(
          {:spawn_executable, System.find_executable("elixir")},
          [
            :binary,
            :exit_status,
            {:line, 1024},
            {:cd, scratch!("t12-decoy")},
            {:env, [{~c"HOME", String.to_charlist(scratch!("t12-decoy-home"))}]},
            {:args, args ++ ["-e", @decoy_node_script]}
          ]
        )

      on_exit(fn -> if Port.info(port), do: Port.close(port) end)
      assert_receive {^port, {:data, {:eol, "DECOY-READY"}}}, 30_000
      %{port: port, name: sname}
    end

    defp contact_child(env, guarded) do
      paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])

      TestIsolation.cmd(
        System.find_executable("elixir"),
        distributed_args("f1_probe") ++
          paths ++ ["-e", @contact_script, TestIsolation.repo(), guarded],
        cd: scratch!("t12"),
        env: [{"HOME", scratch!("t12-home")} | env],
        stderr_to_stdout: true
      )
    end

    defp nodeups(decoy) do
      receive do
        {port, {:data, {:eol, "NODEUP " <> _}}} when port == decoy.port -> 1 + nodeups(decoy)
      after
        500 -> 0
      end
    end

    test "a fixed or production TIGHTBEAM_PORT is refused, with no accept" do
      decoy = decoy!()

      for value <- ["11373", Integer.to_string(decoy.port)] do
        {output, status} = contact_child([{"TIGHTBEAM_PORT", value}], "1")
        assert status == 78, output
        assert output =~ "TIGHTBEAM_PORT=#{value}"
        refute output =~ "CONTACT-DONE"
      end

      Process.sleep(200)
      assert accepts(decoy) == 0

      {output, 0} = contact_child([{"TIGHTBEAM_PORT", Integer.to_string(decoy.port)}], "0")
      assert output =~ "CONTACT-DONE"
      assert accepts(decoy) >= 1, "positive control: the unguarded child must reach the decoy"
    end

    test "a foreign TIGHTBEAM_GATE_NODE is refused, with no node connection" do
      decoy = decoy_node!()
      gate = [{"TIGHTBEAM_AUTHORITATIVE_GATE", "1"}, {"TIGHTBEAM_GATE_NODE", decoy.name}]

      {output, status} = contact_child(gate, "1")
      assert status == 78, output
      assert output =~ "TIGHTBEAM_GATE_NODE=#{inspect(decoy.name)} does not match"
      assert nodeups(decoy) == 0

      {output, 0} = contact_child(gate, "0")
      assert output =~ "CONTACT-DONE"

      assert nodeups(decoy) >= 1,
             "positive control: the unguarded child must reach the decoy node"
    end

    test "the gate claim and CI values must have their fixed shapes" do
      for {env, reason} <- [
            {[{"TIGHTBEAM_AUTHORITATIVE_GATE", "yes"}], "is not the gate claim"},
            {[{"TIGHTBEAM_AUTHORITATIVE_GATE", "1"}], "set without TIGHTBEAM_GATE_NODE"},
            {[{"TIGHTBEAM_GATE_NODE", "tightbeam"}], "does not match"},
            {[{"CANDIDATE_SHA", "ghp_not-a-commit"}], "not a 40-character commit id"},
            {[{"RUNNER_TEMP", "relative/tmp"}], "RUNNER_TEMP is not an absolute path"},
            {[{"RUNNER_TEMP", "/runner/tmp"}, {"DD36_DARWIN_DIAGNOSTIC_DIR", "/elsewhere"}],
             "not a directory under RUNNER_TEMP"}
          ] do
        {output, 78} = preflight_child(scratch!("t12-shape"), env)
        assert output =~ reason
      end

      gate = [
        {"TIGHTBEAM_AUTHORITATIVE_GATE", "1"},
        {"TIGHTBEAM_GATE_NODE", "tightbeam_mix_gate_AbCd1234"},
        {"TIGHTBEAM_PORT", "0"},
        {"CANDIDATE_SHA", String.duplicate("a", 40)}
      ]

      assert {output, 0} = preflight_child(scratch!("t12-shape"), gate)
      assert output =~ "PREFLIGHT-PASSED"
    end
  end

  describe "T8 and T11: the launch lint fails closed" do
    test "T8: every launch form outside the helper is reported; the real tree is clean" do
      source = ~S"""
      defmodule LeakTest do
        use ExUnit.Case, async: true

        test "leaks" do
          System.cmd("tightbeam", ["list"])
          System.shell("tightbeam list")
          Port.open({:spawn_executable, "/bin/sh"}, [])
          :os.cmd(~c"tightbeam list")
          :erlang.open_port({:spawn, ~c"tightbeam list"}, [])
          Tightbeam.TestIsolation.cmd("true", [])
        end
      end
      """

      violations = LaunchIsolationLint.violations_in(%{"test/leak_test.exs" => source}, [])

      for kind <- [
            "System.cmd",
            "System.shell",
            "Port.open",
            ":os.cmd",
            ":erlang.open_port",
            "{:spawn_executable, _} port",
            "{:spawn, _} port"
          ],
          do: assert(Enum.any?(violations, &(&1 =~ " #{kind} in test leaks")), kind)

      refute Enum.any?(violations, &(&1 =~ "TestIsolation.cmd"))
      assert LaunchIsolationLint.violations(TestIsolation.repo()) == []
    end

    test "T11: executed scripts join the parse set; compile-time launches cannot be listed" do
      root = scratch!("t11")
      File.mkdir_p!(Path.join(root, "test/support"))
      File.mkdir_p!(Path.join(root, "scripts"))

      File.write!(Path.join(root, "scripts/child.exs"), ~S"""
      System.cmd("tightbeam", ["list"])
      """)

      File.write!(Path.join(root, "scripts/only_read.exs"), ~S"""
      System.cmd("tightbeam", ["list"])
      """)

      File.write!(Path.join(root, "test/runner_test.exs"), ~S"""
      defmodule RunnerTest do
        use ExUnit.Case, async: true
        @launched System.cmd("true", [])
        System.cmd("true", [])

        test "runs" do
          Tightbeam.TestIsolation.run_script!("scripts/child.exs", [])
          path = "scripts/child.exs"
          Tightbeam.TestIsolation.run_script!(path, [])
          File.read!("scripts/only_read.exs")
          Tightbeam.TestIsolation.cmd("sh", ["scripts/child.exs"])
        end
      end
      """)

      assert "scripts/child.exs" in LaunchIsolationLint.parse_set(root)
      refute "scripts/only_read.exs" in LaunchIsolationLint.parse_set(root)

      violations = LaunchIsolationLint.violations(root)
      assert Enum.any?(violations, &(&1 =~ "scripts/child.exs:1 System.cmd in top level"))
      assert Enum.any?(violations, &(&1 =~ "run_script!/3 with a non-literal path"))
      assert Enum.any?(violations, &(&1 =~ "runs scripts/child.exs outside run_script!/3"))
      assert Enum.count(violations, &(&1 =~ "runs at compile time")) == 2

      sources =
        Map.new(LaunchIsolationLint.parse_set(root), &{&1, File.read!(Path.join(root, &1))})

      listed = [
        %{
          file: "test/runner_test.exs",
          function: :compile_time,
          kind: "System.cmd",
          reason: "an attempt to list a compile-time launch",
          reviewer: "fixture"
        }
      ]

      violations = LaunchIsolationLint.violations_in(sources, listed)
      assert Enum.count(violations, &(&1 =~ "runs at compile time")) == 2
      assert Enum.any?(violations, &(&1 =~ "stale"))
    end
  end

  # Erratum 2 C2, C9: the suite variables and the marker after the repair's setup.
  @suite_preflight_script ~S"""
  [repo, recorded] = System.argv()
  if recorded != "", do: :persistent_term.put({Tightbeam.TestSandboxPreflight, :sandbox_root}, recorded)
  Tightbeam.TestSandboxPreflight.enforce!(repo, :suite)
  IO.puts("PREFLIGHT-PASSED")
  """

  defp suite_preflight_child(env, recorded) do
    paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])
    env = [{"HOME", scratch!("child-home")} | env]

    System.cmd(
      System.find_executable("elixir"),
      paths ++ ["-e", @suite_preflight_script, TestIsolation.repo(), recorded],
      cd: scratch!("t7-suite"),
      env: env,
      stderr_to_stdout: true
    )
  end

  describe "T7 (erratum 2): the repair's suite variables and the marker's lifetime" do
    test "a path-valued suite variable outside the sandbox is refused" do
      for name <- ~w(TIGHTBEAM_TEST_ROOT TIGHTBEAM_BASE_DIR CODEX_HOME RUSTC) do
        {output, 78} = preflight_child(scratch!("t7"), [{name, "/"}])
        assert output =~ "#{name} / is outside the sandbox", name
      end
    end

    test "after the scrub, the suite check needs the recorded marker, unchanged" do
      root = TestIsolation.sandbox_root()
      assert {output, 0} = suite_preflight_child([], root)
      assert output =~ "PREFLIGHT-PASSED"

      {output, 78} = suite_preflight_child([], "")
      assert output =~ "the first sandbox check did not run"

      {output, 78} = suite_preflight_child([], scratch!("other-root"))
      assert output =~ "TIGHTBEAM_TEST_SANDBOX changed after the first check"

      {output, 78} = suite_preflight_child([{"TIGHTBEAM_TEST_SANDBOX", nil}], root)
      assert output =~ "TIGHTBEAM_TEST_SANDBOX is not set"
    end
  end

  test "T15: a sudo stand-in on PATH is refused, naming it" do
    bin = scratch!("t15-bin")
    File.write!(Path.join(bin, "sudo"), "#!/bin/sh\nexit 0\n")
    File.chmod!(Path.join(bin, "sudo"), 0o755)

    {output, 78} =
      preflight_child(scratch!("t15"), [{"PATH", bin <> ":" <> System.fetch_env!("PATH")}])

    assert output =~ "sudo resolves to"

    # Positive control: the same child without the stand-in passes.
    assert {output, 0} = preflight_child(scratch!("t15-base"), [])
    assert output =~ "PREFLIGHT-PASSED"
  end

  test "T17: the release CLI refuses root-admin to a non-root account, whatever its environment" do
    # GITHUB_* is a credential prefix the helper never passes, so CI stands in for
    # the runner-identity variables.
    hostile = [{"SUDO_USER", "george"}, {"CI", "true"}, {"RUNNER_OS", "Linux"}]

    {output, status} =
      TestIsolation.cmd(cli(), ["root-admin", "pairing-code", "--user", "george"],
        cd: scratch!("t17"),
        env: hostile,
        stderr_to_stdout: true
      )

    assert status != 0
    assert output =~ "needs root"
    refute File.read!(cli()) =~ "tightbeam-root-admin-test-seam"
  end

  describe "T13 and T18 (erratum 1 rev 4): privilege launches and environment gates" do
    test "T13: every privilege-raising launch shape fails and cannot be listed" do
      source = ~S"""
      defmodule PrivilegeTest do
        use ExUnit.Case, async: true

        test "escalates" do
          System.cmd("sudo", ["-n", "true"])
          System.cmd("/usr/bin/sudo", ["-n", "true"])
          Tightbeam.TestIsolation.cmd("sh", ["-c", "sudo -n true"])
          prefix = ["sudo", "-n", "env"]
          on_tty(:ctx, ["root-admin"], "", prefix: ["sudo", "-n"])
          assert ["/usr/bin/sudo", "-n", "-H"] == argv()
        end
      end
      """

      violations = LaunchIsolationLint.violations_in(%{"test/privilege_test.exs" => source}, [])
      assert Enum.any?(violations, &(&1 =~ ~s(privilege-raising launch of "sudo")))
      assert Enum.any?(violations, &(&1 =~ ~s(privilege-raising launch of "/usr/bin/sudo")))
      assert Enum.any?(violations, &(&1 =~ "inside a shell command string"))
      assert Enum.any?(violations, &(&1 =~ "argument vector bound to prefix"))
      assert Enum.any?(violations, &(&1 =~ "as a launch prefix (prefix:)"))
      refute Enum.any?(violations, &(&1 =~ "privilege_test.exs:10 "))

      listed = [
        %{
          file: "test/privilege_test.exs",
          function: :fatal,
          kind: ~s(privilege-raising launch of "sudo"),
          reason: "an attempt to list a privilege launch",
          reviewer: "fixture"
        }
      ]

      violations =
        LaunchIsolationLint.violations_in(%{"test/privilege_test.exs" => source}, listed)

      assert Enum.any?(violations, &(&1 =~ ~s(privilege-raising launch of "sudo")))
    end

    test "T18: tags, skips and selection on CI or a privilege probe fail" do
      source = ~S"""
      defmodule GateTest do
        use ExUnit.Case, async: true
        @tag if(System.get_env("CI") == "true", do: [], else: [skip: "CI only"])
        @moduletag skip: System.get_env("GITHUB_ACTIONS") == nil
        @root_capable match?({_, 0}, System.cmd("sudo", ["-n", "true"]))

        test "gated" do
          ExUnit.configure(exclude: if(System.get_env("RUNNER_OS"), do: [], else: [:x]))
          assert System.get_env("CI") in [nil, "true"]
        end
      end
      """

      violations = LaunchIsolationLint.violations_in(%{"test/gate_test.exs" => source}, [])
      assert Enum.any?(violations, &(&1 =~ "module attribute @tag depends on CI"))

      assert Enum.any?(
               violations,
               &(&1 =~ "module attribute @moduletag depends on GITHUB_ACTIONS")
             )

      assert Enum.any?(
               violations,
               &(&1 =~ "module attribute @root_capable depends on a privilege probe")
             )

      assert Enum.any?(violations, &(&1 =~ "ExUnit.configure options depends on RUNNER_OS"))
      refute Enum.any?(violations, &(&1 =~ "gate_test.exs:9 "))
    end

    test "the real tree has no privilege launch or environment gate" do
      assert LaunchIsolationLint.violations(TestIsolation.repo()) == []
    end
  end

  describe "review B1 and B3 on 2a49ae5e" do
    test "B1: an absent forbidden tool is the safe state in the preflight and the helper" do
      root = TestIsolation.sandbox_root()
      test_root = System.get_env("TIGHTBEAM_TEST_ROOT")
      refute TestSandboxPreflight.repair_tripwire?(nil, root, test_root)

      # The suite-phase preflight passes with every forbidden name absent or a
      # tripwire (the normal sandbox state).
      assert {output, 0} = suite_preflight_child([], root)
      assert output =~ "PREFLIGHT-PASSED"

      # A guarded launch whose PATH resolves none of the forbidden names runs.
      assert {"ok\n", 0} =
               TestIsolation.cmd("sh", ["-c", "echo ok"],
                 cd: scratch!("b1"),
                 env: [{"PATH", TestIsolation.toolbox()}]
               )

      # A present forbidden name is still refused, naming it.
      bin = scratch!("b1-bin")
      File.write!(Path.join(bin, "gh"), "#!/bin/sh\nexit 0\n")
      File.chmod!(Path.join(bin, "gh"), 0o755)

      {output, 78} =
        preflight_child(scratch!("b1-pre"), [{"PATH", bin <> ":" <> System.fetch_env!("PATH")}])

      assert output =~ "gh resolves to"
    end

    test "B3: an allowlist reviewer must name a session and its verdict" do
      base = %{file: "test/x_test.exs", function: "test x", kind: "System.cmd", reason: "r"}

      for reviewer <- [
            "fixture",
            "checked in this subject's code review",
            "sanctioned by F1 erratum 2 C6 (PO-bound att_8a1bd48f)",
            "s_0123abcd",
            "s_0123abcd (pending, att_0123abcd)",
            ""
          ] do
        refute LaunchIsolationLint.reviewed_entry?(Map.put(base, :reviewer, reviewer)), reviewer
      end

      assert LaunchIsolationLint.reviewed_entry?(
               Map.put(base, :reviewer, "s_0123abcd (code review asg_x, verdict att_0123abcd)")
             )

      refute LaunchIsolationLint.reviewed_entry?(
               base
               |> Map.put(:reason, " ")
               |> Map.put(:reviewer, "s_0123abcd att_0123abcd")
             )

      violations =
        LaunchIsolationLint.violations_in(
          %{"test/x_test.exs" => "defmodule X do\n  def x, do: :ok\nend\n"},
          [Map.put(base, :reviewer, "fixture")]
        )

      assert Enum.any?(violations, &(&1 =~ "naming a reviewing session (s_…) and its verdict"))
    end
  end

  # CI 45949853409 (macOS): BSD chmod reads a "--" placed after the mode as a file
  # name, where GNU chmod accepts it, so the launcher failed only on macOS. A
  # "--" before the mode is portable; after it, never.
  test "the repository's shell scripts use chmod syntax both BSD and GNU accept" do
    scripts =
      Path.wildcard(Path.join(TestIsolation.repo(), "{scripts,packaging}/**/*.sh"))

    violations =
      for path <- scripts,
          {line, number} <- path |> File.read!() |> String.split("\n") |> Enum.with_index(1),
          code = line |> String.split("#", parts: 2) |> hd(),
          not String.starts_with?(String.trim_leading(line), "#"),
          [_, rest] <- Regex.scan(~r/(?:^|[\s;&|(`])chmod\s+([^;&|`)\n]*)/, code),
          tokens = String.split(rest),
          {options, after_options} =
            Enum.split_while(tokens, &(String.starts_with?(&1, "-") and &1 != "--")),
          _ = options,
          match?([mode, "--" | _] when mode != "--", after_options) do
        "#{Path.relative_to(path, TestIsolation.repo())}:#{number}: #{String.trim(line)}"
      end

    assert violations == [], "chmod with -- after the mode:\n" <> Enum.join(violations, "\n")
  end

  # Ruling art_1adf97db (amended b0 att_124bee40) section 2: a directory shaped
  # like a launcher root, mode 0700 with the marker, to exercise the child's
  # own validation of an inherited root. It is test data, never a run's root.
  defp fake_root! do
    root = TestSandboxPreflight.canonical(scratch!("g-root"))
    File.chmod!(root, 0o700)
    File.write!(Path.join(root, ".tightbeam-test-sandbox"), "")
    File.mkdir_p!(Path.join(root, "home"))
    root
  end

  # Section 3: an enclosing suite root holding the repair's tripwire-bin and
  # tool-bin exactly as config/test.exs writes them.
  defp enclosing_suite! do
    suite =
      Path.join(TestSandboxPreflight.canonical(scratch!("i-enclosing")), "tightbeam-test-1-abc")

    log = Path.join(suite, "forbidden-execution")
    quoted = "'" <> String.replace(log, "'", "'\"'\"'") <> "'"
    File.mkdir_p!(Path.join(suite, "tripwire-bin"))

    for name <- ~w(tightbeam ssh) do
      File.write!(
        Path.join([suite, "tripwire-bin", name]),
        "#!/bin/sh\nif [ \"$#\" = 1 ] && [ \"$1\" = --version ]; then printf 'synthetic 1.0\\n'; exit 0; fi\nprintf '%s\\n' '#{name}' >> #{quoted}\nexit 97\n"
      )
    end

    targets = scratch!("i-toolchain")
    File.mkdir_p!(Path.join(suite, "tool-bin"))

    for name <- ~w(cargo rustc rustdoc) do
      target = Path.join(targets, name)
      File.write!(target, "")
      File.write!(Path.join([suite, "tool-bin", name]), "#!/bin/sh\nexec '#{target}' \"$@\"\n")
    end

    nested = Path.join(suite, "tightbeam-test-2-def")
    File.mkdir_p!(nested)
    %{suite: suite, nested: nested}
  end

  describe "G and I (ruling art_1adf97db): child-root inheritance and nested suites" do
    test "a fixture child validates the root its launcher passed down and launches under it" do
      Tightbeam.GuardRuntimeFixture.run!(
        scratch!("g-child"),
        "sandbox_root_runtime.exs",
        "sandbox-root: " <> TestIsolation.sandbox_root()
      )
    end

    test "a launch may pass down only this VM's own sandbox root" do
      error =
        assert_raise TestIsolation.Refusal, fn ->
          TestIsolation.cmd("true", [], env: [{"TIGHTBEAM_TEST_SANDBOX", fake_root!()}])
        end

      assert error.message =~ "is not this VM's sandbox root"
    end

    test "the child accepts an inherited root only with its identity, containment and cwd" do
      root = fake_root!()
      home = Path.join(root, "home")
      env = %{"HOME" => home, "TIGHTBEAM_TEST_ROOT" => home}
      check = &TestIsolation.check_inherited_root!/4

      # (e) the repository root, exactly, or inside the root.
      assert check.(root, env, TestIsolation.repo(), home) == root
      assert check.(root, env, home, home) == root

      # (d) the suite paths are checked only when set (review att_61a67f96 B1).
      assert check.(root, %{"HOME" => home}, home, home) == root

      refused = fn value, env, cwd, reason ->
        error = assert_raise TestIsolation.Refusal, fn -> check.(value, env, cwd, home) end
        assert error.message =~ reason
      end

      # (e) a repository subdirectory, or anywhere else, is not the repository root.
      refused.(
        root,
        env,
        Path.join(TestIsolation.repo(), "test"),
        "nor is that the repository root"
      )

      refused.(root, env, scratch!("g-elsewhere"), "nor is that the repository root")

      # (e) a session ancestor refuses even inside the root.
      File.mkdir_p!(Path.join(root, "s/inner"))
      File.write!(Path.join(root, "s/.tightbeam-session"), "{}")
      refused.(root, env, Path.join(root, "s/inner"), "is in its ancestry")

      # (d) containment of HOME and the suite paths.
      refused.(root, %{env | "HOME" => scratch!("g-home")}, home, "does not contain HOME")

      refused.(
        root,
        %{env | "TIGHTBEAM_TEST_ROOT" => scratch!("g-test-root")},
        home,
        "does not contain TIGHTBEAM_TEST_ROOT"
      )

      # ...and, once set, must be an absolute path inside the root.
      refused.(root, Map.put(env, "TMPDIR", scratch!("g-tmp")), home, "does not contain TMPDIR")

      refused.(
        root,
        Map.put(env, "TIGHTBEAM_BASE_DIR", "base"),
        home,
        "does not contain TIGHTBEAM_BASE_DIR"
      )

      # (a) a symlinked path to the root.
      link = Path.join(scratch!("g-link"), "root")
      File.ln_s!(root, link)
      refused.(link, env, home, "is not a canonical absolute path")

      # (b) writable by group or others.
      File.chmod!(root, 0o770)
      refused.(root, env, home, "writable by group or others")
      File.chmod!(root, 0o700)

      # (c) no marker.
      File.rm!(Path.join(root, ".tightbeam-test-sandbox"))
      refused.(root, env, home, "has no regular sandbox marker")
    end

    test "a present but empty inherited root refuses, with no fallback to HOME" do
      root = fake_root!()
      home = Path.join(root, "home")

      # Positive control: with the variable absent, this HOME is a valid route.
      assert TestIsolation.child_root!(%{"HOME" => home}, home, home) == root

      # Review att_61a67f96 B2: present, even empty, it is the only route.
      error =
        assert_raise TestIsolation.Refusal, fn ->
          TestIsolation.child_root!(%{"HOME" => home, "TIGHTBEAM_TEST_SANDBOX" => ""}, home, home)
        end

      assert error.message =~ "is not a canonical absolute path"
    end

    test "a nested suite accepts only an enclosing suite's validated repair directories" do
      root = TestIsolation.sandbox_root()
      %{suite: suite, nested: nested} = enclosing_suite!()
      tripwires = Path.join(suite, "tripwire-bin")
      tools = Path.join(suite, "tool-bin")

      assert TestSandboxPreflight.enclosing_repair_dir?(tripwires, root, nested)
      assert TestSandboxPreflight.enclosing_repair_dir?(tools, root, nested)
      assert TestSandboxPreflight.repair_tripwire?(Path.join(tripwires, "ssh"), root, nested)

      # Not a strict ancestor of the nested suite's test root.
      refute TestSandboxPreflight.enclosing_repair_dir?(tripwires, root, suite)
      refute TestSandboxPreflight.enclosing_repair_dir?(tripwires, root, scratch!("i-other"))

      # Not of the repair's suite-root shape.
      odd = Path.join(scratch!("i-odd"), "not-a-suite")
      File.cp_r!(suite, odd)

      refute TestSandboxPreflight.enclosing_repair_dir?(
               Path.join(odd, "tripwire-bin"),
               root,
               Path.join(odd, "tightbeam-test-2-def")
             )

      # A tampered tripwire, or anything extra beside the tool wrappers.
      File.write!(Path.join(tools, "extra"), "")
      refute TestSandboxPreflight.enclosing_repair_dir?(tools, root, nested)
      File.write!(Path.join(tripwires, "ssh"), "#!/bin/sh\nexec ssh \"$@\"\n")
      refute TestSandboxPreflight.enclosing_repair_dir?(tripwires, root, nested)
      refute TestSandboxPreflight.repair_tripwire?(Path.join(tripwires, "ssh"), root, nested)
    end
  end

  # Step 2 R3 (art_e0e81e65): the memory-containment opt-in survives the scrub
  # only as a fixed-shape claim in this VM's application environment.
  describe "Step 2 R3: the memory-containment retained claim" do
    @r3_config_child ~S"""
    [repo, nested_home] = System.argv()
    config = Config.Reader.read!(Path.join(repo, "config/test.exs"), env: :test, target: :host)
    IO.puts("CLAIM=" <> inspect(get_in(config, [:tightbeam, :memory_containment_claim])))

    IO.puts(
      "OS=" <>
        inspect(
          {System.get_env("TIGHTBEAM_MEMORY_CONTAINMENT"),
           System.get_env("TIGHTBEAM_MEMORY_CONTAINMENT_MODE")}
        )
    )

    Application.put_all_env(config)

    # R3-T3: a nested focused Mix run from this claimed VM, launched as the
    # suite launches nested Mix runs (conformance_test.exs): through the L3
    # helper, MIX_ENV=test, a fresh seeded sandbox HOME. Its own config/test.exs
    # captures any claim before its scrub, so its claim is the witness. Reading
    # config/test.exs above gave this VM a fresh TIGHTBEAM_TEST_ROOT, and the
    # nested run's config/config.exs admits only a HOME inside it, so the
    # seeded home is copied there.
    home = Path.join(System.fetch_env!("TIGHTBEAM_TEST_ROOT"), "nested-home")
    File.cp_r!(nested_home, home)

    {nested, status} =
      Tightbeam.TestIsolation.cmd(
        "mix",
        [
          "run",
          "--no-compile",
          "--no-deps-check",
          "--no-start",
          "-e",
          ~s|IO.puts("NESTED=" <> inspect({System.get_env("TIGHTBEAM_MEMORY_CONTAINMENT"), System.get_env("TIGHTBEAM_MEMORY_CONTAINMENT_MODE"), Application.get_env(:tightbeam, :memory_containment_claim)}))|
        ],
        cd: repo,
        env: [{"MIX_ENV", "test"}, {"HOME", home}],
        stderr_to_stdout: true
      )

    IO.puts("NESTED-STATUS=#{status}")
    IO.write(nested)
    """

    @r3_after_suite_child ~S"""
    [suite_tmp, exclude] = System.argv()
    claim = %{mode: "watched"}
    exclusions = if exclude == "exclude", do: [memory_containment: true], else: []
    ExUnit.start(autorun: false, exclude: exclusions)

    ExUnit.after_suite(fn _result ->
      Tightbeam.TestSandboxPreflight.check_memory_containment_ran!(claim, suite_tmp)
      IO.puts("AFTER-SUITE-PASSED")
    end)

    defmodule R3ContainmentStandIn do
      use ExUnit.Case, async: true
      @moduletag :memory_containment

      setup_all do
        File.write!(Path.join(System.argv() |> hd(), "memory-containment-ran"), "")
        :ok
      end

      test "a containment test", do: :ok
    end

    ExUnit.run()
    """

    # A fresh sandbox HOME for a nested Mix run, seeded as conformance_test.exs
    # seeds its nested suites: the Hex archive, rebar3 and the elixir_make cache
    # from the launcher's seeded home, nothing else.
    defp nested_home!(label) do
      home = TestSandboxPreflight.canonical(scratch!(label))
      seeded = Path.join(TestIsolation.sandbox_root(), "home")

      for source <-
            Path.wildcard(Path.join(seeded, ".mix/archives/hex-*")) ++
              Path.wildcard(Path.join(seeded, ".mix/elixir/*/rebar3")) ++
              Path.wildcard(Path.join(seeded, ".cache/elixir_make")) do
        target = Path.join(home, Path.relative_to(source, seeded))
        File.mkdir_p!(Path.dirname(target))
        File.cp_r!(source, target)
      end

      home
    end

    defp nested_mix_claim!(env) do
      {output, status} =
        TestIsolation.cmd(
          "mix",
          [
            "run",
            "--no-compile",
            "--no-deps-check",
            "--no-start",
            "-e",
            ~s|IO.puts("NESTED=" <> inspect(Application.get_env(:tightbeam, :memory_containment_claim)))|
          ],
          cd: TestIsolation.repo(),
          env: [{"MIX_ENV", "test"}, {"HOME", nested_home!("r3-control-home")} | env],
          stderr_to_stdout: true
        )

      assert status == 0, output
      output
    end

    defp r3_child(script, args, env, label) do
      paths = Enum.flat_map(:code.get_path(), &["-pa", to_string(&1)])

      TestIsolation.cmd("elixir", paths ++ ["-e", script | args],
        cd: scratch!(label),
        env: env,
        stderr_to_stdout: true
      )
    end

    test "R3-T1 and R3-T3: a valid pair becomes the claim, leaves the OS environment and reaches no nested run" do
      pair = [
        {"TIGHTBEAM_MEMORY_CONTAINMENT", "1"},
        {"TIGHTBEAM_MEMORY_CONTAINMENT_MODE", "enforced"}
      ]

      # The launcher's seeded home: config/test.exs copies its build material.
      home = [{"HOME", System.user_home!()}]

      {output, 0} =
        r3_child(
          @r3_config_child,
          [TestIsolation.repo(), nested_home!("r3-nested-home")],
          home ++ pair,
          "r3-claim"
        )

      assert output =~ ~s(CLAIM=%{mode: "enforced"})
      assert output =~ "OS={nil, nil}"
      # R3-T3: the nested focused Mix run inherits neither the variables nor the
      # claim; its own pre-scrub capture found nothing.
      assert output =~ "NESTED-STATUS=0", output
      assert output =~ "NESTED={nil, nil, nil}"

      # R3-T3 positive control: the same nested Mix run, handed the pair, does
      # record the claim, so the witness above is not vacuous.
      assert nested_mix_claim!(pair) =~ ~s(NESTED=%{mode: "enforced"})

      assert TestSandboxPreflight.memory_containment_exclusions(%{mode: "enforced"}) == []

      # Positive control: with neither variable set there is no claim, and the
      # :memory_containment tests stay excluded.
      {output, 0} =
        r3_child(
          @r3_config_child,
          [TestIsolation.repo(), nested_home!("r3-none-home")],
          home,
          "r3-none"
        )
      assert output =~ "CLAIM=nil"
      assert TestSandboxPreflight.memory_containment_exclusions(nil) == [memory_containment: true]
    end

    test "R3-T2: every malformed combination refuses at config time, naming the variable and no value" do
      enable = "TIGHTBEAM_MEMORY_CONTAINMENT"
      mode = "TIGHTBEAM_MEMORY_CONTAINMENT_MODE"

      for {env, named} <- [
            {[{enable, "1"}], enable},
            {[{mode, "watched"}], mode},
            {[{enable, "zz-r3-enable"}, {mode, "watched"}], enable},
            {[{enable, "1"}, {mode, "zz-r3-mode"}], mode},
            {[{enable, ""}, {mode, ""}], enable},
            {[{enable, "1"}, {mode, ""}], mode}
          ] do
        {output, status} = preflight_child(scratch!("r3-shape"), env)
        assert status != 0, inspect(env)
        assert output =~ named, inspect(env)
        refute output =~ "zz-r3-", inspect(env)

        assert_raise RuntimeError, fn ->
          TestSandboxPreflight.memory_containment_claim!(Map.new(env))
        end
      end

      error =
        assert_raise RuntimeError, fn ->
          TestSandboxPreflight.memory_containment_claim!(%{
            enable => "zz-r3-enable",
            mode => "watched"
          })
        end

      refute error.message =~ "zz-r3-enable"

      # Control: both fixed shapes pass the preflight and become the claim.
      for valid <- ~w(watched enforced) do
        assert {output, 0} =
                 preflight_child(scratch!("r3-shape"), [{enable, "1"}, {mode, valid}])

        assert output =~ "PREFLIGHT-PASSED"

        assert TestSandboxPreflight.memory_containment_claim!(%{enable => "1", mode => valid}) ==
                 %{mode: valid}
      end

      assert TestSandboxPreflight.memory_containment_claim!(%{}) == nil
    end

    test "R3-T4: a claimed run whose containment tests were all excluded fails after the suite" do
      suite_tmp = scratch!("r3-after-suite")
      home = [{"HOME", scratch!("r3-home")}]

      {output, status} = r3_child(@r3_after_suite_child, [suite_tmp, "exclude"], home, "r3-t4")
      assert status != 0
      assert output =~ "the memory-containment claim is set but no :memory_containment test ran"
      refute output =~ "AFTER-SUITE-PASSED"

      # Control: the same claimed run with the containment test executed passes.
      ran_tmp = scratch!("r3-after-suite-ran")
      {output, 0} = r3_child(@r3_after_suite_child, [ran_tmp, "run"], home, "r3-t4-ran")
      assert output =~ "AFTER-SUITE-PASSED"
    end
  end

  # Step 2 R1 (art_e0e81e65 as amended by art_ac61e504): the hook runner's marker
  # route, declared synthetic markers, narrowing, and the two routes that never
  # cross. "Refuses exactly" is a Tightbeam.TestIsolation.Refusal with the exact
  # M-text, raised before any process starts: each refused script would leave
  # `ran` behind if it had run.
  describe "Step 2 R1: declared markers and the hook runner (T4)" do
    alias Tightbeam.{CursorHookRunner, FixtureSession}

    defp canon(path), do: TestSandboxPreflight.canonical(path)
    defp suite_root, do: canon(System.fetch_env!("TIGHTBEAM_TEST_ROOT"))
    defp m(given, text), do: "refusing to launch in #{given}: #{text} (wi_34a7be66)"
    defp marker(dir), do: Path.join(canon(dir), ".tightbeam-session")

    # D under the suite root, the narrowed root S = D/root, the cwd S/work.
    defp t4!(label) do
      d = scratch!(label)
      s = Path.join(d, "root")
      work = Path.join(s, "work")
      File.mkdir_p!(work)
      %{d: d, s: s, work: work, ran: Path.join(d, "ran")}
    end

    defp hook(script, cwd, opts), do: CursorHookRunner.run(script, cwd, opts)

    defp refused!(ctx, cwd, opts, expected) do
      error =
        assert_raise TestIsolation.Refusal, fn ->
          hook("printf ran > '#{ctx.ran}'", cwd, Keyword.put_new(opts, :test_root, ctx.s))
        end

      assert error.message == expected
      refute File.exists?(ctx.ran), "a refused launch started no process"
    end

    defp scope!(dir, statutes) do
      File.write!(
        Path.join(dir, ".tightbeam-rail-scope.json"),
        JSON.encode!(%{"archetype" => "r1-fixture", "statutes" => statutes})
      )
    end

    # Beside the suite root: inside the sandbox, outside the suite root.
    defp beside!(label) do
      dir =
        Path.join(TestIsolation.sandbox_root(), "#{label}-#{System.unique_integer([:positive])}")

      File.mkdir_p!(dir)
      on_exit(fn -> File.rm_rf!(dir) end)
      refute TestSandboxPreflight.inside?(dir, suite_root())
      dir
    end

    test "R1-T1: the hook runner refuses a cwd, PATH or anchor outside its bounds" do
      ctx = t4!("r1-t1")
      repo = canon(TestIsolation.repo())

      refused!(
        ctx,
        repo,
        [test_root: nil],
        m(repo, "#{repo} is outside the test root #{suite_root()}")
      )

      refused!(
        ctx,
        ctx.work,
        [cursor_project_dir: repo],
        m(ctx.work, "#{repo} is outside the test root #{canon(ctx.s)}")
      )

      error =
        assert_raise TestIsolation.Refusal, fn ->
          FixtureSession.marker_cmd("sh", ["-c", "printf ran > '#{ctx.ran}'"],
            cd: ctx.work,
            env: [{"PATH", System.get_env("PATH")}, {"HOOK_STDIN", ""}]
          )
        end

      assert error.message ==
               m(
                 ctx.work,
                 "the hook runner's PATH must be the repository release directory, then the suite PATH"
               )

      refute File.exists?(ctx.ran)
    end

    test "R1-T2: an admitted runner resolves the repo build; the suite PATH, the tripwire" do
      ctx = t4!("r1-t2")
      release = canon(Path.join(TestIsolation.repo(), "cli/target/release"))

      {out, 0} = hook("command -v tightbeam", ctx.work, test_root: ctx.s)
      assert String.trim(out) == Path.join(release, "tightbeam")

      {out, 0} = TestIsolation.cmd("sh", ["-c", "command -v tightbeam"], cd: ctx.work)
      # The suite PATH holds config/test.exs's own (uncanonicalised) suite root.
      assert String.trim(out) ==
               Path.join([System.fetch_env!("TIGHTBEAM_TEST_ROOT"), "tripwire-bin", "tightbeam"])
    end

    # R1-T3, wired (correction of the accepted B2 head's unwired decoy). The
    # observation entry's real `tightbeam tool-call-observed` is session-only, so
    # under the hook runner's marker route it can never reach a gateway: there
    # the only session files are non-JSON declared markers, and a gateway
    # session refuses with M6. The decoy is therefore wired on F1's gateway
    # route, Tightbeam.FixtureSession.cmd/3, under a recorded fixture session
    # naming it. The same entry, the same route and environment, run with the
    # fixture `tightbeam` (guarded) reaches nothing, and run with the real CLI
    # (positive control) reaches the decoy.
    test "R1-T3: the observation entry runs the fixture; the wired decoy proves the real CLI would reach it" do
      ctx = t4!("r1-t3")
      decoy = decoy!()

      FixtureSession.write!(Path.join(ctx.s, ".tightbeam-session"), %{
        url: "http://127.0.0.1:#{decoy.port}",
        token: "decoy-token",
        sessionKey: "agent:r1-t3-decoy"
      })

      fixture_dir = Path.join(ctx.d, "fixture")
      File.mkdir_p!(fixture_dir)
      ran = Path.join(fixture_dir, "fixture-ran")

      File.write!(
        Path.join(fixture_dir, "tightbeam"),
        "#!/bin/sh\nprintf ran > '#{ran}'\nexit 0\n"
      )

      File.chmod!(Path.join(fixture_dir, "tightbeam"), 0o755)

      stdin =
        JSON.encode!(%{
          "hook_event_name" => "beforeShellExecution",
          "command" => "tightbeam artifact-record --kind report",
          "cwd" => ctx.work,
          "sandbox" => false
        })

      entry = %{"hooks" => %{"PreToolUse" => [Tightbeam.Rails.observation_entry()]}}

      run = fn compiled ->
        %{"hooks" => %{"beforeShellExecution" => [%{"command" => command}]}} = compiled

        FixtureSession.cmd("sh", ["-c", "printf '%s' \"$HOOK_STDIN\" | ( #{command} )"],
          cd: ctx.work,
          env: [{"HOOK_STDIN", stdin}, {"PATH", FixtureSession.hook_path()}],
          stderr_to_stdout: true
        )
      end

      # Guarded: the entry compiled with the fixture ahead of PATH.
      {_, 0} = run.(Tightbeam.Harness.CursorRails.compile(entry, path: fixture_dir))
      assert File.read!(ran) == "ran"
      Process.sleep(200)
      assert accepts(decoy) == 0, "the fixture ran, not the real CLI"

      # Positive control: the same entry with the real CLI reaches the decoy.
      {output, 0} = run.(Tightbeam.Harness.CursorRails.compile(entry))
      Process.sleep(200)
      assert accepts(decoy) >= 1, "the decoy is wired: #{output}"
    end

    test "T4-a: a decoy above the root is never read" do
      ctx = t4!("t4-a")
      File.write!(Path.join(ctx.d, ".tightbeam-session"), "decoy")
      File.chmod!(Path.join(ctx.d, ".tightbeam-session"), 0o000)

      refused!(
        ctx,
        ctx.work,
        [],
        m(ctx.work, "#{marker(ctx.d)} is outside the test root #{canon(ctx.s)}")
      )
    end

    test "T4-b: a declared inside marker does not let the walk pass the root" do
      ctx = t4!("t4-b")
      File.write!(Path.join(ctx.d, ".tightbeam-session"), "decoy")
      File.chmod!(Path.join(ctx.d, ".tightbeam-session"), 0o000)
      FixtureSession.declare_marker!(ctx.s, "inside-marker")

      refused!(
        ctx,
        ctx.work,
        [],
        m(ctx.work, "#{marker(ctx.d)} is outside the test root #{canon(ctx.s)}")
      )
    end

    test "T4-c and T4-p: a declared inside marker is found and bounds the walk at S" do
      ctx = t4!("t4-c")
      FixtureSession.declare_marker!(ctx.s, "inside-marker")
      scope!(ctx.s, ["r1.member"])

      assert {_, 0} =
               hook("tightbeam rail-scope-check --statute r1.member", ctx.work, test_root: ctx.s)

      assert {_, 1} =
               hook("tightbeam rail-scope-check --statute r1.other", ctx.work, test_root: ctx.s)

      # T4-p: with T4-g (the decoy above S is real) and R2-T1 (the product walk
      # never inspects above S), this shows a valid S admits and bounds the walk.
    end

    test "T4-d: an undeclared inside marker refuses" do
      ctx = t4!("t4-d")
      File.write!(Path.join(ctx.s, ".tightbeam-session"), "inside-marker")

      refused!(
        ctx,
        ctx.work,
        [],
        m(ctx.work, "#{marker(ctx.s)} is not a declared fixture marker")
      )
    end

    test "T4-e: an altered marker refuses (writable, or changed bytes)" do
      ctx = t4!("t4-e")
      path = FixtureSession.declare_marker!(ctx.s, "inside-marker")
      File.chmod!(path, 0o644)
      refused!(ctx, ctx.work, [], m(ctx.work, "#{marker(ctx.s)} was altered after declaration"))

      ctx = t4!("t4-e-bytes")
      path = FixtureSession.declare_marker!(ctx.s, "inside-marker")
      File.chmod!(path, 0o644)
      File.write!(path, "inside-marker\n")
      File.chmod!(path, 0o444)
      refused!(ctx, ctx.work, [], m(ctx.work, "#{marker(ctx.s)} was altered after declaration"))
    end

    test "T4-f: declaration bounds; nothing is written or recorded" do
      ctx = t4!("t4-f")
      outside = beside!("t4-f-outside")

      assert_raise TestIsolation.Refusal, fn ->
        FixtureSession.declare_marker!(outside, "inside-marker")
      end

      refute File.exists?(Path.join(outside, ".tightbeam-session"))

      for token <- [~s({"url":"http://127.0.0.1:1"}), "http://127.0.0.1:1", "tbc_SYNTHETIC0"] do
        assert_raise TestIsolation.Refusal, fn -> FixtureSession.declare_marker!(ctx.s, token) end
        refute File.exists?(Path.join(ctx.s, ".tightbeam-session"))
      end

      File.write!(Path.join(ctx.s, ".tightbeam-session"), "existing")

      assert_raise TestIsolation.Refusal, fn ->
        FixtureSession.declare_marker!(ctx.s, "inside-marker")
      end

      assert File.read!(Path.join(ctx.s, ".tightbeam-session")) == "existing"
      # Not recorded either: the marker route still finds it undeclared.
      refused!(
        ctx,
        ctx.work,
        [],
        m(ctx.work, "#{marker(ctx.s)} is not a declared fixture marker")
      )
    end

    test "T4-g: the decoy above S is real (raw positive control, root unset)" do
      ctx = t4!("t4-g")
      File.write!(Path.join(ctx.d, ".tightbeam-session"), "decoy")
      scope!(ctx.d, ["r1.member"])

      {_, status} =
        raw_cli(["rail-scope-check", "--statute", "r1.member"], ctx.work, scratch!("t4-g-home"), [
          {"TIGHTBEAM_TEST_ROOT", nil}
        ])

      assert status == 0, "unbounded, rail-scope-check selects the decoy's directory"
    end

    test "T4-h: plain TestIsolation.cmd keeps its strict refusal under a declared marker" do
      ctx = t4!("t4-h")
      FixtureSession.declare_marker!(ctx.s, "inside-marker")

      error =
        assert_raise TestIsolation.Refusal, fn ->
          TestIsolation.cmd("sh", ["-c", "printf ran > '#{ctx.ran}'"], cd: ctx.work)
        end

      assert error.message ==
               "refusing to launch in #{Path.expand(ctx.work)}: #{marker(ctx.s)} is in its ancestry (wi_34a7be66)"

      refute File.exists?(ctx.ran)
    end

    test "T4-i: the marker route refuses a fixture gateway session (M6), reaching nothing" do
      ctx = t4!("t4-i")
      decoy = decoy!()

      FixtureSession.write!(Path.join(ctx.s, ".tightbeam-session"), %{
        url: "http://127.0.0.1:#{decoy.port}",
        token: "decoy-token"
      })

      refused!(
        ctx,
        ctx.work,
        [],
        m(ctx.work, "#{marker(ctx.s)} is a fixture gateway session, not a declared marker")
      )

      Process.sleep(200)
      assert accepts(decoy) == 0
    end

    test "T4-j: the gateway route refuses a declared marker (M7) before any decode" do
      ctx = t4!("t4-j")
      FixtureSession.declare_marker!(ctx.s, "inside-marker")

      expected =
        "refusing to launch: #{marker(ctx.s)} is a declared synthetic marker, not a fixture gateway session (wi_34a7be66)"

      error =
        assert_raise TestIsolation.Refusal, fn ->
          FixtureSession.cmd("sh", ["-c", "printf ran > '#{ctx.ran}'"], cd: ctx.work)
        end

      assert error.message == expected

      # port_open/2 refuses on its route before it looks at the port name, so the
      # name here is deliberately not a process launch: nothing could start
      # even if the refusal were missing, and no spawn tuple needs a listing.
      error =
        assert_raise TestIsolation.Refusal, fn ->
          FixtureSession.port_open({:fd, 0, 1}, [:binary, cd: ctx.work])
        end

      assert error.message == expected
      refute File.exists?(ctx.ran)
    end

    test "T4-k: mixed ancestry refuses on both routes" do
      decoy = decoy!()
      gateway = %{url: "http://127.0.0.1:#{decoy.port}", token: "decoy-token"}

      ctx = t4!("t4-k1")
      w = Path.join(ctx.s, "w")
      x = Path.join(w, "x")
      File.mkdir_p!(x)
      FixtureSession.declare_marker!(w, "inner-marker")
      FixtureSession.write!(Path.join(ctx.s, ".tightbeam-session"), gateway)

      refused!(
        ctx,
        x,
        [],
        m(x, "#{marker(ctx.s)} is a fixture gateway session, not a declared marker")
      )

      ctx = t4!("t4-k2")
      w = Path.join(ctx.s, "w")
      x = Path.join(w, "x")
      File.mkdir_p!(x)
      FixtureSession.write!(Path.join(w, ".tightbeam-session"), gateway)
      FixtureSession.declare_marker!(ctx.s, "outer-marker")

      error =
        assert_raise TestIsolation.Refusal, fn ->
          FixtureSession.cmd("sh", ["-c", "printf ran > '#{ctx.ran}'"], cd: x)
        end

      assert error.message ==
               "refusing to launch: #{marker(ctx.s)} is a declared synthetic marker, not a fixture gateway session (wi_34a7be66)"

      refute File.exists?(ctx.ran)
      Process.sleep(200)
      assert accepts(decoy) == 0
    end

    test "T4-l and T4-m: a narrowed root outside the suite root refuses (M5)" do
      ctx = t4!("t4-l")
      beside = beside!("t4-l-beside")

      expected =
        m(
          ctx.work,
          "TIGHTBEAM_TEST_ROOT #{canon(beside)} is not inside the suite test root #{suite_root()}"
        )

      refused!(ctx, ctx.work, [test_root: beside], expected)

      link = Path.join(ctx.d, "link")
      File.ln_s!(beside, link)
      refused!(ctx, ctx.work, [test_root: link], expected)
    end

    test "T4-n: a narrowed root must contain the cwd, the anchor and every marker" do
      ctx = t4!("t4-n")
      other = Path.join(ctx.d, "other")
      File.mkdir_p!(other)

      refused!(
        ctx,
        other,
        [],
        m(other, "#{canon(other)} is outside the test root #{canon(ctx.s)}")
      )

      refused!(
        ctx,
        ctx.work,
        [cursor_project_dir: other],
        m(ctx.work, "#{canon(other)} is outside the test root #{canon(ctx.s)}")
      )

      FixtureSession.declare_marker!(ctx.d, "outer-marker")

      refused!(
        ctx,
        ctx.work,
        [],
        m(ctx.work, "#{marker(ctx.d)} is outside the test root #{canon(ctx.s)}")
      )
    end

    test "T4-o: a narrowed root equal to the suite root is no narrowing" do
      ctx = t4!("t4-o")
      FixtureSession.declare_marker!(ctx.d, "d-marker")
      scope!(ctx.d, ["r1.member"])
      work = Path.join(ctx.d, "work")
      File.mkdir_p!(work)

      {out, 0} =
        hook(
          "printf '%s\\n' \"$TIGHTBEAM_TEST_ROOT\"; tightbeam rail-scope-check --statute r1.member",
          work,
          test_root: suite_root()
        )

      assert String.trim(out) == suite_root()
    end
  end
end
