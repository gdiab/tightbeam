defmodule Tightbeam.FixtureSession do
  @moduledoc false

  # Some tests exercise the CLI's session discovery itself: they write a
  # .tightbeam-session under the sandbox naming one of their own loopback Bandit
  # listeners (or a port they closed on purpose) and run the CLI from inside
  # that tree. Tightbeam.TestIsolation refuses every session ancestor, so these
  # launches go through here instead (F1, wi_34a7be66; reviewer ruling on
  # session_cli). write!/2 writes such a file and records its exact path and
  # URL. cmd/3 and port_open/2 accept the nearest session file only if it lies
  # inside the sandbox, names a loopback address, and carries exactly the URL
  # recorded for that file (the live gateway is on loopback too, so loopback
  # alone is not enough); then they apply the isolation helper's cwd and env
  # rules. A launch with no session ancestor goes to Tightbeam.TestIsolation.
  #
  # Such a launch does not inherit the suite's own TIGHTBEAM_BASE_DIR (the test
  # setup's base): since F2 (wi_34a7be66) a set TIGHTBEAM_BASE_DIR is an explicit
  # base that outranks the session file under test. A test that means an explicit
  # base beside its session file declares one.
  #
  # Step 2 R1 (art_e0e81e65 as amended by art_ac61e504): a second, separate kind
  # of record, the declared synthetic marker. declare_marker!/2 writes an
  # identity-free .tightbeam-session holding only a short token, read-only, inside
  # the suite test root. Only marker_cmd/3 (the marker route, the hook runner's
  # one entry) admits on such markers; it never admits a gateway session. cmd/3,
  # port_open/2 and check!/2 (the gateway route) never admit on a marker and
  # refuse any marker at or above their cwd before reading any session file.
  # Tightbeam.TestIsolation and Tightbeam.TestSandboxPreflight are unchanged.

  alias Tightbeam.{TestIsolation, TestSandboxPreflight}

  @recorded {__MODULE__, :recorded}
  @marker_token ~r/\A[a-z][a-z0-9-]{0,63}\z/
  @hook_fixture_env ~w(HOOK_STDIN CURSOR_PROJECT_DIR)
  @no_identity_env ~w(TIGHTBEAM_URL TIGHTBEAM_TOKEN TIGHTBEAM_BASE_DIR)

  @doc """
  Write a fixture .tightbeam-session at `path` and record its URL. The file
  may only be written inside the sandbox or the test tmp root.
  """
  def write!(path, fields) do
    dir = path |> Path.expand() |> Path.dirname() |> TestSandboxPreflight.canonical()

    unless TestSandboxPreflight.inside?(dir, TestIsolation.sandbox_root()) or
             TestSandboxPreflight.inside?(dir, TestIsolation.test_tmp()),
           do: refuse!("a fixture session may not be written at #{path}")

    File.write!(path, JSON.encode!(fields))
    recorded = :persistent_term.get(@recorded, %{})
    key = TestSandboxPreflight.canonical(path)
    :persistent_term.put(@recorded, Map.put(recorded, key, Map.fetch!(fields, :url)))
  end

  @doc """
  Declare a synthetic marker: write `dir/.tightbeam-session` holding exactly
  `token`, make it read-only and record it as `{:marker, token}` (Step 2 R1,
  amendment 1 §2.2). It refuses, writing and recording nothing, unless `token`
  matches `#{inspect(Regex.source(@marker_token))}` (so a JSON object, URL or
  credential can never be a marker), the canonical `dir` lies inside the
  canonical suite TIGHTBEAM_TEST_ROOT, and no marker exists there yet.
  """
  def declare_marker!(dir, token) do
    unless is_binary(token) and Regex.match?(@marker_token, token),
      do: refuse!("a fixture marker token must match #{Regex.source(@marker_token)}")

    real_dir = TestSandboxPreflight.canonical(dir)
    suite = suite_test_root!()

    unless TestSandboxPreflight.inside?(real_dir, suite),
      do: refuse!("a fixture marker may not be declared at #{real_dir}: outside #{suite}")

    marker = Path.join(real_dir, ".tightbeam-session")

    if match?({:ok, _}, File.lstat(marker)),
      do: refuse!("a fixture marker already exists at #{marker}")

    File.write!(marker, token)
    File.chmod!(marker, 0o444)
    recorded = :persistent_term.get(@recorded, %{})
    :persistent_term.put(@recorded, Map.put(recorded, marker, {:marker, token}))
    marker
  end

  @doc """
  The PATH a hook-runner launch must declare (Step 2 R1 (b)): the canonical
  repository release directory, then the suite PATH's entries, unchanged.
  """
  def hook_path do
    release =
      TestSandboxPreflight.canonical(Path.join(TestIsolation.repo(), "cli/target/release"))

    Enum.join([release | String.split(System.get_env("PATH", ""), ":", trim: true)], ":")
  end

  @doc """
  The marker route (Step 2 R1, amendment 1 §2.1 (a)): System.cmd/3 for the
  hook runner, and its only entry. In order, before anything starts:

    1. M5: a declared TIGHTBEAM_TEST_ROOT must lie canonically inside the suite
       root (it may only narrow; equal is no narrowing);
    2. M4: the cwd and a non-empty CURSOR_PROJECT_DIR anchor lie inside the
       launch's root;
    3. R1 (b): the declared PATH is exactly hook_path/0, the declared variables
       are L2's allowlist plus HOOK_STDIN and CURSOR_PROJECT_DIR, and none of
       TIGHTBEAM_URL, TIGHTBEAM_TOKEN or TIGHTBEAM_BASE_DIR is declared; the
       inherited suite TIGHTBEAM_BASE_DIR is dropped;
    4. every .tightbeam-session at or above each start, found as
       Preflight.session_ancestor/1 finds one but without stopping at the
       first, nearest first: none found hands the launch to
       Tightbeam.TestIsolation.cmd/3 unchanged; otherwise each must be inside
       the root (M1), not a gateway session (M6), a declared marker (M2) and
       unaltered (M3), and the launch then applies L3's executable and env
       rules.

  No fallback: the real CLI's bounded dispatch walk meeting a declared marker
  stops on it, since it is not JSON. Before F2's recompose, in the official
  21858b93 pre-F2 snapshot (cli/src/dispatch.rs:2374-2379), discover_with's
  first statement is the session walk with `?`, whose "malformed session file"
  error returns before any URL, token, base or default branch; after F2 the
  unreadable session is the selection's result (F2-1, H10b). Nothing is dialled.
  """
  def marker_cmd(command, args, opts \\ []) do
    given = opts |> Keyword.fetch!(:cd) |> to_string()

    declared =
      for {key, value} <- Keyword.get(opts, :env, []),
          do: {to_string(key), value && to_string(value)}

    suite = suite_test_root!()
    root = launch_root!(given, declared, suite)
    cwd = TestSandboxPreflight.canonical(given)

    anchor =
      case List.keyfind(declared, "CURSOR_PROJECT_DIR", 0) do
        {_, value} when value not in [nil, ""] -> TestSandboxPreflight.canonical(value)
        _ -> nil
      end

    starts = Enum.reject([cwd, anchor], &is_nil/1)

    for start <- starts,
        not TestSandboxPreflight.inside?(start, root),
        do: marker_refuse!(given, "#{start} is outside the test root #{root}")

    hook_conditions!(given, declared)
    env = declared ++ [{"TIGHTBEAM_BASE_DIR", nil}]
    opts = Keyword.put(opts, :env, env)

    case sessions_at_or_above(starts) do
      [] ->
        TestIsolation.cmd(command, args, opts)

      found ->
        Enum.each(found, &admit_marker!(&1, given, root))
        TestIsolation.executable!(command, cwd)
        TestIsolation.env!(env)
        System.cmd(command, args, Keyword.put(opts, :cd, cwd))
    end
  end

  @doc "System.cmd/3 from inside a fixture session tree."
  def cmd(command, args, opts \\ []) do
    case session_for(Keyword.get(opts, :cd)) do
      nil ->
        TestIsolation.cmd(command, args, opts)

      {session, cd} ->
        check!(session, cd)
        TestIsolation.executable!(command, cd)
        declared = Keyword.get(opts, :env, [])
        TestIsolation.env!(declared)

        env =
          if Enum.any?(declared, fn {key, _} -> to_string(key) == "TIGHTBEAM_BASE_DIR" end),
            do: declared,
            else: [{"TIGHTBEAM_BASE_DIR", nil} | declared]

        System.cmd(command, args, Keyword.put(opts, :env, env))
    end
  end

  @doc "Port.open/2 from inside a fixture session tree."
  def port_open(name, opts) do
    cd = with {:cd, value} <- List.keyfind(opts, :cd, 0), do: to_string(value)

    case session_for(cd) do
      nil ->
        TestIsolation.port_open(name, opts)

      {session, cd} ->
        check!(session, cd)

        TestIsolation.port_executable!(name, cd)

        declared =
          for {key, value} <- with({:env, env} <- List.keyfind(opts, :env, 0), do: env) || [],
              do: {to_string(key), if(value in [false, nil], do: nil, else: to_string(value))}

        TestIsolation.env!(declared)

        env = with({:env, env} <- List.keyfind(opts, :env, 0), do: env) || []

        env =
          if Enum.any?(declared, fn {key, _} -> key == "TIGHTBEAM_BASE_DIR" end),
            do: env,
            else: [{~c"TIGHTBEAM_BASE_DIR", false} | env]

        Port.open(name, List.keystore(opts, :env, 0, {:env, env}))
    end
  end

  defp session_for(nil), do: nil

  defp session_for(cd) do
    case TestSandboxPreflight.session_ancestor(cd) do
      nil -> nil
      session -> {session, to_string(cd)}
    end
  end

  defp check!(session, cd) do
    # Step 2 R1 (amendment 1 §2.1 (b)): never admit on a declared marker, nearest
    # or anywhere above, and refuse before any session file is decoded.
    for found <- sessions_at_or_above([TestSandboxPreflight.canonical(cd)]),
        match?({:marker, _}, recorded(found)),
        do: refuse!("#{found} is a declared synthetic marker, not a fixture gateway session")

    root = TestIsolation.sandbox_root()
    real = TestSandboxPreflight.canonical(session)
    recorded = :persistent_term.get(@recorded, %{}) |> Map.get(real)

    unless TestSandboxPreflight.inside?(real, root),
      do: refuse!("#{session} is outside the sandbox #{root}")

    url = session |> File.read!() |> JSON.decode!() |> Map.get("url")

    unless TestIsolation.loopback?(url),
      do: refuse!("#{session} names #{inspect(url)}, not a loopback address")

    unless is_binary(recorded) and url == recorded,
      do:
        refuse!(
          "#{session} names #{inspect(url)}, not the fixture gateway this test " <>
            "recorded for it (#{inspect(recorded)})"
        )

    real_cd = TestSandboxPreflight.canonical(cd)

    unless TestSandboxPreflight.inside?(real_cd, root) or
             TestSandboxPreflight.inside?(real_cd, TestIsolation.repo()),
           do: refuse!("#{cd} is neither the repository nor the sandbox")
  end

  defp suite_test_root! do
    case System.get_env("TIGHTBEAM_TEST_ROOT") do
      root when is_binary(root) and root != "" -> TestSandboxPreflight.canonical(root)
      _ -> refuse!("TIGHTBEAM_TEST_ROOT is not set")
    end
  end

  # M5 (amendment 1 §2.5): a declared root may only narrow the suite root.
  defp launch_root!(given, declared, suite) do
    case List.keyfind(declared, "TIGHTBEAM_TEST_ROOT", 0) do
      {_, value} when is_binary(value) ->
        narrowed = TestSandboxPreflight.canonical(value)

        unless TestSandboxPreflight.inside?(narrowed, suite),
          do:
            marker_refuse!(
              given,
              "TIGHTBEAM_TEST_ROOT #{narrowed} is not inside the suite test root #{suite}"
            )

        narrowed

      _ ->
        suite
    end
  end

  # R1 (b)'s remaining conditions, against the launch's root.
  defp hook_conditions!(given, declared) do
    for {key, _} <- declared,
        key in @no_identity_env,
        do: marker_refuse!(given, "the hook runner may not declare #{key}")

    for {key, _} <- declared,
        key not in TestSandboxPreflight.allowed_env() and key not in @hook_fixture_env,
        do: marker_refuse!(given, "the hook runner may not declare #{key}")

    unless List.keyfind(declared, "PATH", 0) == {"PATH", hook_path()},
      do:
        marker_refuse!(
          given,
          "the hook runner's PATH must be the repository release directory, then the suite PATH"
        )

    :ok
  end

  # Every .tightbeam-session at or above each start, nearest first, found exactly
  # as Preflight.session_ancestor/1 finds the first one.
  defp sessions_at_or_above(starts) do
    starts
    |> Enum.flat_map(fn start ->
      start
      |> Stream.unfold(fn
        nil -> nil
        "/" -> {"/", nil}
        dir -> {dir, Path.dirname(dir)}
      end)
      |> Enum.map(&Path.join(&1, ".tightbeam-session"))
      |> Enum.filter(&(TestSandboxPreflight.file_type(&1) != nil))
    end)
    |> Enum.uniq()
  end

  defp recorded(session),
    do: :persistent_term.get(@recorded, %{}) |> Map.get(TestSandboxPreflight.canonical(session))

  # Amendment 1 §2.3 (2), in the stated order: location (M1), then kind (M6
  # gateway, M2 undeclared), then contents (M3).
  defp admit_marker!(found, given, root) do
    marker = TestSandboxPreflight.canonical(found)

    unless TestSandboxPreflight.inside?(marker, root),
      do: marker_refuse!(given, "#{marker} is outside the test root #{root}")

    token =
      case recorded(marker) do
        {:marker, token} ->
          token

        url when is_binary(url) ->
          marker_refuse!(given, "#{marker} is a fixture gateway session, not a declared marker")

        _ ->
          marker_refuse!(given, "#{marker} is not a declared fixture marker")
      end

    unaltered? =
      case File.lstat(found) do
        {:ok, %File.Stat{type: :regular, mode: mode}} ->
          Bitwise.band(mode, 0o222) == 0 and File.read(found) == {:ok, token}

        _ ->
          false
      end

    unless unaltered?, do: marker_refuse!(given, "#{marker} was altered after declaration")
  end

  defp marker_refuse!(given, message),
    do:
      raise(TestIsolation.Refusal,
        message: "refusing to launch in #{given}: #{message} (wi_34a7be66)"
      )

  defp refuse!(message),
    do: raise(TestIsolation.Refusal, message: "refusing to launch: #{message} (wi_34a7be66)")
end
