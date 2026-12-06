defmodule Tightbeam.CursorHookRunner do
  @moduledoc false

  # Step 2 R1 (art_e0e81e65 as amended by art_ac61e504): the one hook-runner
  # helper. It runs a compiled Cursor hook command as Cursor does, a shell
  # command with the hook payload on stdin, and it launches only through the
  # marker route, Tightbeam.FixtureSession.marker_cmd/3, never cmd/3, port_open/2
  # or System.cmd/3. The launch declares exactly R1 (b)'s variables: PATH (the
  # canonical repository release directory first, so a hook's bare `tightbeam`
  # is the build under test, then the suite PATH), HOOK_STDIN, and when given
  # CURSOR_PROJECT_DIR and a narrowed TIGHTBEAM_TEST_ROOT.

  alias Tightbeam.FixtureSession

  @doc """
  Run `script` with `cd: cwd` through the marker route. Options:
  `:hook_stdin` (default ""), `:cursor_project_dir`, `:test_root` and
  `:stderr_to_stdout` (default false).
  """
  def run(script, cwd, opts \\ []) do
    env =
      [{"PATH", FixtureSession.hook_path()}, {"HOOK_STDIN", Keyword.get(opts, :hook_stdin, "")}] ++
        optional("CURSOR_PROJECT_DIR", Keyword.get(opts, :cursor_project_dir)) ++
        optional("TIGHTBEAM_TEST_ROOT", Keyword.get(opts, :test_root))

    FixtureSession.marker_cmd("sh", ["-c", script],
      cd: cwd,
      env: env,
      stderr_to_stdout: Keyword.get(opts, :stderr_to_stdout, false)
    )
  end

  defp optional(_name, nil), do: []
  defp optional(name, value), do: [{name, value}]
end
