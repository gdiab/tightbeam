defmodule Tightbeam.SiriusLawContinuityTest do
  @moduledoc """
  Sirius law continuity. On a 0.1.16 identity shaped like Sirius, first boot
  writes no identity, and every 0.1.16 law entry keeps reaching every live
  role, including `default` and archetypes the agentic-engineering receipt
  does not claim.
  """

  use Tightbeam.TestCase, async: false

  alias Tightbeam.{Archetypes, DB, Gateway, Identity, Rails, RailScope, RulePreflight, Rules}
  alias Tightbeam.Schema
  alias Tightbeam.Identity.RailScopeMigration

  @bundle "agentic-engineering"
  @learned_statute "engineering-no-reset"
  @learned_rule "delivery-needs-work-item"
  @org_statute "po-display"
  @briefing_rule "harklight-decision-request-briefing"
  @briefing_path "rules/harklight-decision-request-briefing.toml"
  @roles ["#{@bundle}.coder", "#{@bundle}.reviewer", "reviewer-code", "reviewer-spec", "default"]
  @refs ["main", "tightbeam/live", "tightbeam/upstream"]
  @seeds ~w(rails/github-auth.toml rails/tightbeam-probe.toml rules/row-reaction-handoff.toml rules/row-reaction-work-items.toml)

  setup do
    base_dir = Path.join(System.tmp_dir!(), "sirius-law-#{System.unique_integer([:positive])}")
    File.mkdir_p!(base_dir)
    on_exit(fn -> File.rm_rf!(base_dir) end)
    db = start_supervised!({DB, path: ":memory:", name: nil})
    :ok = Schema.ensure_all(db)
    %{base: base_dir, db: db, dir: Path.join(base_dir, "identity")}
  end

  test "first boot leaves identity untouched and qualifies only database rows", ctx do
    sirius_shaped_identity!(ctx.base)
    insert_sessions!(ctx.db)
    before = snapshot(ctx.dir)

    report = RailScopeMigration.first_boot!(ctx.base, ctx.db)

    assert report["status"] == "identity-deferred"
    assert snapshot(ctx.dir) == before
    assert RailScopeMigration.identity_deferred?(ctx.db)

    assert {:ok, [[0]]} =
             DB.query(
               ctx.db,
               "SELECT COUNT(*) FROM rail_scope_migrations WHERE migrationId='rail-scope-v1'"
             )

    assert sessions(ctx.db) == [
             {"s1", "#{@bundle}.coder"},
             {"s2", "reviewer-code"},
             {"s3", "reviewer-spec"},
             {"s4", "default"}
           ]

    # Booting again changes nothing.
    assert RailScopeMigration.first_boot!(ctx.base, ctx.db)["status"] == "identity-deferred"
    assert snapshot(ctx.dir) == before
  end

  test "every 0.1.16 law entry reaches every live role after first boot", ctx do
    sirius_shaped_identity!(ctx.base)
    _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    before = snapshot(ctx.dir)
    verbs = Map.keys(Gateway.handlers(%{db: ctx.db, wake_tick_ms: 60_000}))

    {archetypes, statutes, rules} =
      RailScopeMigration.with_served_law!(ctx.base, ctx.db, fn law_base, revision ->
        {Archetypes.load!(law_base), Rails.load!(law_base),
         Rules.load!(ctx.base, verbs,
           law_base: law_base,
           revision: revision,
           builtin_defaults: true
         )}
      end)

    for role <- @roles do
      assert Map.has_key?(archetypes, role), "#{role} is not served"
      active = JSON.decode!(Rails.session_scope_content(role))["statutes"]
      assert @learned_statute in active, "#{role} lost #{@learned_statute}"
      assert @org_statute in active, "#{role} lost #{@org_statute}"
    end

    assert %{archetypes: ["*"]} = Enum.find(statutes, &(&1.name == @learned_statute))
    assert %{archetypes: ["*"]} = Enum.find(rules, &(&1.name == @learned_rule))
    assert %{archetypes: ["*"]} = Enum.find(rules, &(&1.name == @briefing_rule))
    assert snapshot(ctx.dir) == before
    assert Path.wildcard(Path.join(ctx.base, ".identity-law-*")) == []

    # The official conversion keeps the learned statute only on claimed archetypes.
    official = RailScopeMigration.plan!(ctx.base)

    assert [%{"archetypes" => claimed}] =
             Toml.decode!(official.writes["kungfu/#{@bundle}/rails/engineering.toml"])["statute"]

    assert Enum.sort(claimed) == ["#{@bundle}.coder", "#{@bundle}.reviewer"]
  end

  # The gateway's own boot step, on a persistent admitted database: the stock
  # step converts identity, removes the briefing placeholder and narrows law.
  test "gateway first boot writes no identity and serves every baseline entry to every role",
       ctx do
    {base, db} = admitted_base!(ctx.base)
    sirius_shaped_identity!(base)
    insert_sessions!(db)
    dir = Path.join(base, "identity")
    before = snapshot(dir)

    assert :ok = Gateway.prepare_store_and_law!(%{base_dir: base, db: db})

    assert snapshot(dir) == before
    assert RailScopeMigration.identity_deferred?(db)
    assert File.regular?(Path.join(dir, @briefing_path))

    assert {:ok, [["rail-scope-v1-identity-deferred"]]} =
             DB.query(db, "SELECT migrationId FROM rail_scope_migrations")

    served = served_law(@roles)
    baseline = baseline_entries()

    for role <- @roles do
      assert baseline -- served[role] == [], "#{role} misses #{inspect(baseline -- served[role])}"
    end

    # A restart serves the same law and still writes nothing.
    assert :ok = Gateway.prepare_store_and_law!(%{base_dir: base, db: db})
    assert snapshot(dir) == before
    assert served_law(@roles) == served
  end

  # Schema work publishes the new build-owner marker, after which the previous
  # build refuses the base. An identity refusal must come before it.
  test "an identity refusal stops gateway boot before schema work and the build-owner marker",
       ctx do
    {base, db} = admitted_base!(ctx.base, ensure_schema: false)
    sirius_shaped_identity!(base)
    dir = Path.join(base, "identity")
    marker = Path.join(base, "build-owner.json")
    tables = fn -> DB.query(db, "SELECT name FROM sqlite_schema ORDER BY name") end
    tables_before = tables.()

    refusals = [
      {fn -> File.write!(Path.join(dir, "dirty.md"), "operator work") end,
       fn -> File.rm!(Path.join(dir, "dirty.md")) end, ~r/clean identity worktree/},
      {fn ->
         File.mkdir_p!(Path.join(dir, "kungfu/other"))

         File.write!(
           Path.join(dir, "kungfu/other/installed.toml"),
           ~s(name = "other"\npaths = ["rails/engineering.toml"]\n)
         )

         commit!(dir)
       end,
       fn ->
         File.rm_rf!(Path.join(dir, "kungfu/other"))
         commit!(dir)
       end, ~r/rail scoping migration stopped/}
    ]

    for {break, repair, refusal} <- refusals do
      break.()
      before = snapshot(dir)

      assert_raise ArgumentError, refusal, fn ->
        Gateway.prepare_store_and_law!(%{base_dir: base, db: db})
      end

      refute File.exists?(marker)
      assert tables.() == tables_before
      assert snapshot(dir) == before
      repair.()
    end

    # The same base boots once the identity is repaired, and only then gains
    # its schema and marker.
    assert :ok = Gateway.prepare_store_and_law!(%{base_dir: base, db: db})
    assert File.regular?(marker)
    refute tables.() == tables_before
    assert RailScopeMigration.identity_deferred?(db)
  end

  # Main seeds a new installation with the Tour Guide archetype, which the plan
  # moves out of the upstream baseline. Such a database has no earlier law to
  # keep; an existing database holding the same identity still defers.
  test "a database born with its identity takes the stock first boot; an existing one defers",
       ctx do
    {base, db} = admitted_base!(ctx.base, ensure_schema: false)
    Tightbeam.FirstRunTour.init_identity!(base, db)
    dir = Path.join(base, "identity")
    assert File.regular?(Path.join(dir, "archetypes/tour-guide.toml"))

    existing = Path.join(ctx.base, "existing")
    File.mkdir_p!(existing)
    File.cp_r!(dir, Path.join(existing, "identity"))
    before = snapshot(Path.join(existing, "identity"))

    assert :ok = Gateway.prepare_store_and_law!(%{base_dir: base, db: db})

    assert {:ok, [["rail-scope-v1"]]} =
             DB.query(db, "SELECT migrationId FROM rail_scope_migrations")

    refute RailScopeMigration.identity_deferred?(db)

    assert %{"status" => "identity-deferred"} =
             RailScopeMigration.first_boot!(existing, ctx.db)

    assert snapshot(Path.join(existing, "identity")) == before
    assert RailScopeMigration.identity_deferred?(ctx.db)
  end

  test "law published after first boot is still served in the legacy-flat view", ctx do
    sirius_shaped_identity!(ctx.base)
    _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)

    # An operator edit adds a role and publishes it; the deferral still stands.
    File.write!(
      Path.join(ctx.dir, "archetypes/release-manager.toml"),
      ~s(name = "release-manager"\nskills = []\nwhere = ["*"]\n)
    )

    commit!(ctx.dir)
    before = snapshot(ctx.dir)

    Gateway.load_law!(%{base_dir: ctx.base, db: ctx.db})

    assert RailScopeMigration.identity_deferred?(ctx.db)
    served = served_law(["release-manager" | @roles])

    for role <- ["release-manager" | @roles] do
      assert baseline_entries() -- served[role] == [], "#{role} misses law"
    end

    assert snapshot(ctx.dir) == before
  end

  test "rule preflight of a pending upgrade loads the legacy-flat view", ctx do
    sirius_shaped_identity!(ctx.base)
    before = snapshot(ctx.dir)

    assert %{complete: true} = RulePreflight.run(ctx.base, :pending_upgrade)

    for role <- @roles do
      active = JSON.decode!(Rails.session_scope_content(role))["statutes"]
      assert @learned_statute in active, "#{role} lost #{@learned_statute} in preflight"
    end

    assert snapshot(ctx.dir) == before
  end

  test "a relearn merge left open on a deferred identity does not stop boot", ctx do
    sirius_shaped_identity!(ctx.base)
    merge_head = Path.join(ctx.dir, ".git/MERGE_HEAD")
    File.write!(merge_head, git!(ctx.dir, ["rev-parse", "main"]) <> "\n")

    assert_raise ArgumentError, ~r/relearn merge is in progress/, fn ->
      RailScopeMigration.first_boot!(ctx.base, ctx.db)
    end

    File.rm!(merge_head)
    deferred = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    File.write!(merge_head, git!(ctx.dir, ["rev-parse", "main"]) <> "\n")

    assert %{"status" => "identity-deferred", "source_revision" => revision} = deferred

    assert %{"status" => "identity-deferred", "source_revision" => ^revision} =
             RailScopeMigration.first_boot!(ctx.base, ctx.db)

    statutes =
      RailScopeMigration.with_served_law!(ctx.base, ctx.db, fn law_base, _ ->
        Rails.load!(law_base)
      end)

    assert %{archetypes: ["*"]} = Enum.find(statutes, &(&1.name == @learned_statute))
  end

  test "a migration stop refuses first boot before identity or rows change", ctx do
    sirius_shaped_identity!(ctx.base)
    insert_sessions!(ctx.db)
    File.mkdir_p!(Path.join(ctx.dir, "kungfu/other"))

    File.write!(
      Path.join(ctx.dir, "kungfu/other/installed.toml"),
      ~s(name = "other"\npaths = ["rails/engineering.toml"]\n)
    )

    commit!(ctx.dir)
    before = snapshot(ctx.dir)
    rows = sessions(ctx.db)

    assert_raise ArgumentError, ~r/rail scoping migration stopped/, fn ->
      RailScopeMigration.first_boot!(ctx.base, ctx.db)
    end

    assert snapshot(ctx.dir) == before
    assert sessions(ctx.db) == rows
    refute RailScopeMigration.identity_deferred?(ctx.db)
  end

  test "a fresh identity boots without identity writes", ctx do
    assert :initialized = Identity.init!(ctx.base)
    before = snapshot(ctx.dir)

    assert RailScopeMigration.first_boot!(ctx.base, ctx.db)["status"] in [
             "complete",
             "identity-deferred"
           ]

    assert snapshot(ctx.dir) == before
  end

  # Sirius-shaped 0.1.16 identity: the agentic-engineering receipt claims flat
  # archetypes and flat unscoped law, but not reviewer-code or reviewer-spec;
  # one organization statute is unclaimed; the 0.1.17 seeds are absent; the
  # 0.1.17 briefing placeholder is present, as on Sirius.
  defp sirius_shaped_identity!(base) do
    assert :initialized = Identity.init!(base)
    dir = Path.join(base, "identity")
    Enum.each(@seeds, &File.rm(Path.join(dir, &1)))
    Enum.each(~w(archetypes rails rules kungfu/#{@bundle}), &File.mkdir_p!(Path.join(dir, &1)))

    for name <- ~w(coder reviewer reviewer-code reviewer-spec) do
      File.write!(
        Path.join(dir, "archetypes/#{name}.toml"),
        ~s(name = "#{name}"\nskills = []\nwhere = ["*"]\n)
      )
    end

    File.write!(Path.join(dir, "rails/engineering.toml"), """
    [[statute]]
    name = "#{@learned_statute}"
    on = "tool-call"
    tool = "Bash"
    action = "git-reset-hard"
    text = "Never discard another agent's work."
    """)

    File.write!(Path.join(dir, "rails/po-display.toml"), """
    [[statute]]
    name = "#{@org_statute}"
    on = "tool-call"
    tool = "Bash"
    pattern = "po-display-fixture"
    text = "Organization statute."
    """)

    File.write!(Path.join(dir, "rules/delivery.toml"), """
    [[rule]]
    name = "#{@learned_rule}"
    verb = "assign"
    text = "Learned delivery law."
    deny_when = [{ fact = "caller.origin_class", op = "eq", value = "user" }]
    """)

    File.cp!(
      Path.join(__DIR__, "fixtures/identity/obsolete-briefing-placeholder.toml"),
      Path.join(dir, @briefing_path)
    )

    File.write!(Path.join(dir, "kungfu/#{@bundle}/manifest.toml"), """
    name = "#{@bundle}"
    purpose = "Fixture engineering practice."
    root_archetype = "coder"
    """)

    paths = [
      "archetypes/coder.toml",
      "archetypes/reviewer.toml",
      "rails/engineering.toml",
      "rules/delivery.toml",
      "kungfu/#{@bundle}/manifest.toml"
    ]

    File.write!(
      Path.join(dir, "kungfu/#{@bundle}/installed.toml"),
      "name = \"#{@bundle}\"\npaths = #{inspect(paths)}\n"
    )

    commit!(dir)
  end

  # A base directory with a persistent database admitted for a fixture payload,
  # as the gateway's startup requires.
  defp admitted_base!(root, opts \\ []) do
    base = Path.join(root, "install")
    package = Path.join(root, "fixture")
    payload = Path.join(package, "release/lib/tightbeam-0.1.17")

    for {path, bytes} <- [
          {"package.json", ~s({"name":"tightbeam"})},
          {"bin/tightbeam", "fixture cli"},
          {"bin/tightbeam-gateway", "fixture gateway"},
          {"release/lib/tightbeam-0.1.17/ebin/fixture.beam", "fixture beam"},
          {"release/lib/tightbeam-0.1.17/priv/fixture", "fixture content"}
        ] do
      File.mkdir_p!(Path.dirname(Path.join(package, path)))
      File.write!(Path.join(package, path), bytes)
    end

    File.mkdir_p!(base)

    db =
      start_supervised!(
        {DB,
         path: Path.join(base, "state.db"), name: nil, guard_inputs: [], payload_root: payload},
        id: :admitted_db
      )

    if Keyword.get(opts, :ensure_schema, true), do: :ok = Schema.ensure_all(db)
    {base, db}
  end

  # Kind-qualified names of the baseline entries the fixture's 0.1.16 identity
  # serves to every archetype.
  defp baseline_entries do
    Enum.sort([
      "statute:#{@learned_statute}",
      "statute:#{@org_statute}",
      "rule:#{@learned_rule}",
      "rule:#{@briefing_rule}"
    ])
  end

  # The law the gateway serves now, per archetype: every loaded statute, rule,
  # policy and reaction whose scope covers that archetype.
  defp served_law(roles) do
    snapshot = Rules.effective_snapshot()

    entries =
      Enum.map(Rails.statutes(), &{"statute", &1}) ++
        Enum.map(snapshot.rules, &{"rule", &1}) ++
        Enum.map(snapshot.policies, &{"policy", &1}) ++
        Enum.map(Map.get(snapshot, :reactions, []), &{"reaction", &1})

    Map.new(roles, fn role ->
      {role,
       for(
         {kind, law} <- entries,
         RailScope.matches_agents?(law.archetypes, [role]),
         do: "#{kind}:#{law.name}"
       )
       |> Enum.sort()}
    end)
  end

  defp insert_sessions!(db) do
    for {key, archetype} <- [
          {"s1", "coder"},
          {"s2", "reviewer-code"},
          {"s3", "reviewer-spec"},
          {"s4", "default"}
        ] do
      assert {:ok, _} =
               DB.query(
                 db,
                 "INSERT INTO sessions(sessionKey,displayName,ownerUserId,origin,archetype,harness,provider,model,createdAt,updatedAt) VALUES(?1,?1,'george','user:george',?2,'claude','anthropic','fixture-model',1,1)",
                 [key, archetype]
               )
    end
  end

  defp sessions(db) do
    {:ok, rows} = DB.query(db, "SELECT sessionKey,archetype FROM sessions ORDER BY sessionKey")
    Enum.map(rows, &List.to_tuple/1)
  end

  # Identity refs, worktree status and every worktree file's bytes.
  defp snapshot(dir) do
    files =
      for path <- Path.wildcard(Path.join(dir, "**/*")),
          File.regular?(path),
          do: {path, File.read!(path)}

    {Enum.map(@refs, &git!(dir, ["rev-parse", &1])), git!(dir, ["status", "--porcelain"]), files}
  end

  defp commit!(dir) do
    git!(dir, ["add", "-A"])
    git!(dir, ["commit", "-m", "fixture: Sirius-shaped 0.1.16 identity"])
    git!(dir, ["update-ref", "refs/heads/tightbeam/live", git!(dir, ["rev-parse", "main"])])
  end

  defp git!(dir, args) do
    env = [
      {"GIT_AUTHOR_NAME", "Tightbeam Fixture"},
      {"GIT_AUTHOR_EMAIL", "fixture@tightbeam.local"},
      {"GIT_COMMITTER_NAME", "Tightbeam Fixture"},
      {"GIT_COMMITTER_EMAIL", "fixture@tightbeam.local"}
    ]

    case System.cmd("git", args, cd: dir, env: env, stderr_to_stdout: true) do
      {output, 0} -> String.trim(output)
      {output, status} -> raise "git #{Enum.join(args, " ")} failed (#{status}): #{output}"
    end
  end
end
