defmodule Tightbeam.SiriusLawContinuityRealIdentityTest do
  @moduledoc """
  Sirius law continuity on a copy of a real installed identity.

  Skipped unless `SIRIUS_LAW_CONTINUITY_REAL_BASE` names a directory holding
  `identity/` (a copy of an installed identity git repository) and
  `deferral.json` (the `reportJson` of its `rail-scope-v1-identity-deferred`
  row). The test copies `identity/` into a scratch directory; it never writes
  the named directory.
  """

  use Tightbeam.TestCase, async: false

  alias Tightbeam.{DB, Gateway, Rails, Schema}
  alias Tightbeam.Identity.RailScopeMigration

  @real System.get_env("SIRIUS_LAW_CONTINUITY_REAL_BASE")
  @flat_statutes ~w(no-git-checkout-discard no-git-clean-force no-git-reset-hard no-git-restore no-git-stash)

  if is_nil(@real) do
    @moduletag skip: "set SIRIUS_LAW_CONTINUITY_REAL_BASE to a copy of a real identity"
  end

  # The flat no-git-* statutes are served bare beside uncle-enzo's qualified
  # copies. Active rows naming the bare statutes stay as they are, and neither
  # preflight nor a deferred first boot refuses.
  test "rows naming the served flat no-git statutes do not stop a deferred boot" do
    base = Path.join(System.tmp_dir!(), "sirius-real-#{System.unique_integer([:positive])}")
    File.mkdir_p!(base)
    on_exit(fn -> File.rm_rf!(base) end)
    dir = Path.join(base, "identity")
    File.mkdir_p!(dir)
    # Copy the contents, so a symlinked source is read and never shared.
    {_, 0} = System.cmd("cp", ["-a", Path.join(@real, "identity") <> "/.", dir])

    db = start_supervised!({DB, path: ":memory:", name: nil})
    :ok = Schema.ensure_all(db)

    {:ok, _} =
      DB.query(
        db,
        "INSERT INTO rail_scope_migrations(migrationId,reportJson,completedAt) VALUES('rail-scope-v1-identity-deferred',?1,1)",
        [File.read!(Path.join(@real, "deferral.json")) |> String.trim()]
      )

    for {name, index} <- Enum.with_index(@flat_statutes) do
      {:ok, _} =
        DB.query(
          db,
          "INSERT INTO escalation_waivers(id,raiserId,statuteName,grantedBy,grantedAt) VALUES(?2,'session:s1',?1,'user:george',1)",
          [name, "ew_#{index}"]
        )

      {:ok, _} =
        DB.query(
          db,
          "INSERT INTO rail_remedy_episodes(statute,subject,status,occurrence,rewakeCount,claimToken,openedAt) VALUES(?1,?2,'live',1,0,?2,1)",
          [name, "subject-#{index}"]
        )

      {:ok, _} =
        DB.query(
          db,
          "INSERT INTO recurrence_suppression_episodes(statute,targetSession,subject,fingerprintDigest,generation,openedEvidenceSequence,openedOccurrenceSequence) VALUES(?1,'s1',?2,'fp',1,1,1)",
          [name, "subject-#{index}"]
        )

      {:ok, _} =
        DB.query(
          db,
          "INSERT INTO wakes(wakeId,sessionKey,origin,prompt,dueAt,createdAt,state,deliveryRule,selectedPolicyName) VALUES(?2,'s1','remedy:'||?1,'p',1,1,'pending',?1,?1)",
          [name, "wake-#{index}"]
        )

      {:ok, _} =
        DB.query(
          db,
          "INSERT INTO decision_requests(id,kind,raiserId,ownerUserId,raisedAt,deadlineAt,statuteName,actionKey,question,context,status) VALUES(?2,'statute','session:s1','user:george',1,2,?1,'action','q','c','open')",
          [name, "dr-#{index}"]
        )
    end

    rows = rows(db)
    before = snapshot(dir)

    assert :ok = RailScopeMigration.first_boot_preflight!(base, db)
    assert %{"status" => "identity-deferred"} = RailScopeMigration.first_boot!(base, db)
    assert rows(db) == rows
    assert snapshot(dir) == before

    Gateway.load_law!(%{base_dir: base, db: db})

    for name <- @flat_statutes do
      assert %{archetypes: ["*"]} = Enum.find(Rails.statutes(), &(&1.name == name))
      assert Enum.find(Rails.statutes(), &(&1.name == "uncle-enzo." <> name))
    end
  end

  defp rows(db) do
    for sql <- [
          "SELECT id,statuteName FROM escalation_waivers ORDER BY id",
          "SELECT subject,statute FROM rail_remedy_episodes ORDER BY subject",
          "SELECT subject,statute FROM recurrence_suppression_episodes ORDER BY subject",
          "SELECT wakeId,deliveryRule,selectedPolicyName,origin FROM wakes ORDER BY wakeId",
          "SELECT id,statuteName FROM decision_requests ORDER BY id"
        ] do
      {:ok, rows} = DB.query(db, sql)
      rows
    end
  end

  defp snapshot(dir) do
    git = fn args ->
      {out, 0} = System.cmd("git", ["--no-optional-locks" | args], cd: dir)
      out
    end

    files =
      for path <- Path.wildcard(Path.join(dir, "**/*"), match_dot: true),
          not String.contains?(path, "/.git/"),
          File.regular?(path),
          do: {path, File.read!(path)}

    {git.(["for-each-ref"]), git.(["status", "--porcelain"]),
     File.read!(Path.join(dir, ".git/index")), Enum.sort(files)}
  end
end
