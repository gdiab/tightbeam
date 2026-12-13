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
  # A kungfu-qualified live role; organization-wide law must reach it too.
  @kungfu_role "uncle-enzo.exec"
  @refs ["main", "tightbeam/live", "tightbeam/upstream", "tightbeam/product-baseline"]
  @row_families ~w(waiver remedy recurrence-episode recurrence-delivery recurrence-observation recurrence-receipt recurrence-event wake-delivery wake-policy wake-origin decision-request)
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
    # A tracked file with a stale cached stat: a status run that may take
    # optional locks would refresh and rewrite the index.
    File.touch!(Path.join(dir, "rails/po-display.toml"), System.os_time(:second) - 3600)
    before = snapshot(dir)

    assert :ok = Gateway.prepare_store_and_law!(%{base_dir: base, db: db})

    assert snapshot(dir) == before
    assert RailScopeMigration.identity_deferred?(db)
    assert File.regular?(Path.join(dir, @briefing_path))

    assert {:ok, [["rail-scope-v1-identity-deferred"]]} =
             DB.query(db, "SELECT migrationId FROM rail_scope_migrations")

    roles = [@kungfu_role | @roles]
    served = served_law(roles)
    baseline = baseline_entries()

    for role <- roles do
      assert baseline -- served[role] == [], "#{role} misses #{inspect(baseline -- served[role])}"
    end

    # Released statutes are served as 0.1.16 wrote them, enforcement included.
    for file <- ["rails/engineering.toml", "rails/po-display.toml"] do
      %{"statute" => [written]} = Toml.decode!(File.read!(Path.join(dir, file)))
      assert_served_as_written!(written)
    end

    # A restart serves the same law and still writes nothing.
    assert :ok = Gateway.prepare_store_and_law!(%{base_dir: base, db: db})
    assert snapshot(dir) == before
    assert served_law(roles) == served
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

  test "a deferred identity serves tightbeam/live, not an unpublished main", ctx do
    sirius_shaped_identity!(ctx.base)
    _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)

    # An unpublished commit on main drops the organization statute and adds
    # another; neither change is served, and the reload does not refuse.
    File.rm!(Path.join(ctx.dir, "rails/po-display.toml"))

    File.write!(Path.join(ctx.dir, "rails/unpublished.toml"), """
    [[statute]]
    name = "unpublished-statute"
    on = "tool-call"
    tool = "Bash"
    pattern = "unpublished-fixture"
    text = "Not yet published."
    """)

    git!(ctx.dir, ["add", "-A"])
    git!(ctx.dir, ["commit", "-m", "fixture: unpublished main"])
    refute git!(ctx.dir, ["rev-parse", "main"]) == git!(ctx.dir, ["rev-parse", "tightbeam/live"])

    Gateway.load_law!(%{base_dir: ctx.base, db: ctx.db})
    served = served_law(@roles)

    for role <- @roles do
      assert "statute:#{@org_statute}" in served[role]
      refute "statute:unpublished-statute" in served[role]
    end
  end

  # A deferred boot serves the published revision. Without a merge in
  # progress, preflight plans main and requires main to be that revision, so
  # the plan it checks is the law that will be served.
  test "without a merge, preflight requires main to be the published revision", ctx do
    sirius_shaped_identity!(ctx.base)

    for deferred? <- [false, true] do
      if deferred?, do: _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)
      File.write!(Path.join(ctx.dir, "unpublished.md"), "operator work #{deferred?}")
      git!(ctx.dir, ["add", "-A"])
      git!(ctx.dir, ["commit", "-m", "fixture: unpublished main"])

      assert_raise ArgumentError, ~r/requires main and tightbeam\/live to match/, fn ->
        RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
      end

      git!(ctx.dir, ["reset", "--hard", "tightbeam/live"])
    end

    assert RailScopeMigration.identity_deferred?(ctx.db)
  end

  # A database born with its identity takes `run!/2`, which plans in the
  # official view; its preflight refuses what that boot would refuse.
  test "a database born with its identity is preflighted in the official view", ctx do
    {:ok, :ok} = DB.transaction(ctx.db, &Tightbeam.FirstRunTour.mark_fresh_in_txn/1)
    sirius_shaped_identity!(ctx.base)
    official_only_stop!(ctx.dir)

    assert_raise ArgumentError, ~r/rail scoping migration stopped/, fn ->
      RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    end

    assert_raise ArgumentError, ~r/rail scoping migration stopped/, fn ->
      RailScopeMigration.first_boot!(ctx.base, ctx.db)
    end
  end

  # With a merge open, main may differ from the published revision. Preflight
  # plans the published revision, which is what deferred boot serves.
  test "an open merge on a deferred base plans the published revision, not main", ctx do
    sirius_shaped_identity!(ctx.base)
    _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    clean = git!(ctx.dir, ["rev-parse", "main"])

    for owner <- ["dup-a", "dup-b"] do
      File.mkdir_p!(Path.join(ctx.dir, "kungfu/#{owner}"))

      File.write!(
        Path.join(ctx.dir, "kungfu/#{owner}/installed.toml"),
        ~s(name = "#{owner}"\npaths = ["rules/delivery.toml"]\n)
      )
    end

    commit!(ctx.dir)
    git!(ctx.dir, ["reset", "--hard", clean])
    File.write!(Path.join(ctx.dir, ".git/MERGE_HEAD"), clean <> "\n")

    assert_raise ArgumentError, ~r/dup-a and dup-b/, fn ->
      RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    end

    assert_raise ArgumentError, ~r/dup-a and dup-b/, fn ->
      Gateway.load_law!(%{base_dir: ctx.base, db: ctx.db})
    end
  end

  # Sirius serves five flat no-git-* statutes under their bare names beside
  # uncle-enzo's qualified copies. In the legacy-flat view a bare name with a
  # flat owner means the flat rail, so active rows naming it stay as they are
  # and do not stop boot. The official view still treats the name as ambiguous.
  test "rows naming a served flat statute stay bare beside a kungfu copy of its name", ctx do
    sirius_shaped_identity!(ctx.base)
    # A receipt-released flat statute shared by two bundles, and an
    # organization flat statute shared by one.
    guard_bundle!(ctx.dir, "guard", [@learned_statute, @org_statute])
    guard_bundle!(ctx.dir, "warden", [@learned_statute])
    commit!(ctx.dir)
    insert_rows_naming!(ctx.db, @org_statute)
    rows = insert_rows_naming!(ctx.db, @learned_statute)

    assert :ok = RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    assert %{"status" => "identity-deferred"} = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    assert rows_naming(ctx.db) == rows

    # Every later deferred boot re-runs the row pass; it still passes.
    assert %{"status" => "identity-deferred"} = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    assert rows_naming(ctx.db) == rows

    Gateway.load_law!(%{base_dir: ctx.base, db: ctx.db})
    assert %{archetypes: ["*"]} = Enum.find(Rails.statutes(), &(&1.name == @learned_statute))
    assert Enum.find(Rails.statutes(), &(&1.name == "guard.#{@learned_statute}"))

    flat = RailScopeMigration.plan!(ctx.base, nil, nil, law_view: :legacy_flat)
    assert flat.rail_map[@learned_statute] == @learned_statute
    assert flat.rail_map[@org_statute] == @org_statute
    # The official view, which the stock conversion uses, still refuses both.
    official = RailScopeMigration.plan!(ctx.base)
    assert official.rail_map[@learned_statute] == :ambiguous
    assert official.rail_map[@org_statute] == :ambiguous
  end

  # Two bundles share a short name and no flat rail declares it: a bare
  # reference has no served owner, so the row pass still refuses.
  test "a short name with no flat owner stays ambiguous and refuses", ctx do
    sirius_shaped_identity!(ctx.base)
    guard_bundle!(ctx.dir, "guard", "shared-guard")
    guard_bundle!(ctx.dir, "warden", "shared-guard")
    commit!(ctx.dir)
    before = snapshot(ctx.dir)

    flat = RailScopeMigration.plan!(ctx.base, nil, nil, law_view: :legacy_flat)
    assert flat.rail_map["shared-guard"] == :ambiguous

    # Each row family refuses on its own.
    for family <- @row_families do
      insert_row_naming!(ctx.db, family, "shared-guard")
      rows = rows_naming(ctx.db)

      assert_raise ArgumentError, ~r/names ambiguous rail shared-guard/, fn ->
        RailScopeMigration.first_boot!(ctx.base, ctx.db)
      end

      assert rows_naming(ctx.db) == rows, family
      clear_rows!(ctx.db)
    end

    assert snapshot(ctx.dir) == before
    refute RailScopeMigration.identity_deferred?(ctx.db)

    # A base that already deferred, as Sirius has, refuses on each later boot.
    assert %{"status" => "identity-deferred"} = RailScopeMigration.first_boot!(ctx.base, ctx.db)

    for family <- @row_families do
      insert_row_naming!(ctx.db, family, "shared-guard")
      rows = rows_naming(ctx.db)

      assert_raise ArgumentError, ~r/names ambiguous rail shared-guard/, fn ->
        RailScopeMigration.first_boot!(ctx.base, ctx.db)
      end

      assert rows_naming(ctx.db) == rows, family
      clear_rows!(ctx.db)
    end

    assert snapshot(ctx.dir) == before
    assert RailScopeMigration.identity_deferred?(ctx.db)
  end

  # A flat rule and a kungfu statute share a short name. A row naming the
  # statute cannot mean the flat rule, so the name stays ambiguous.
  test "a flat rail of another kind does not resolve a shared short name", ctx do
    sirius_shaped_identity!(ctx.base)
    guard_bundle!(ctx.dir, "guard", [@learned_rule])
    commit!(ctx.dir)

    flat = RailScopeMigration.plan!(ctx.base, nil, nil, law_view: :legacy_flat)
    assert flat.rail_map[@learned_rule] == :ambiguous
    insert_row_naming!(ctx.db, "remedy", @learned_rule)

    assert_raise ArgumentError, ~r/names ambiguous rail #{@learned_rule}/, fn ->
      RailScopeMigration.first_boot!(ctx.base, ctx.db)
    end
  end

  # Sirius already holds the deferral row, so every later boot re-plans.
  test "a base that already deferred still refuses a dirty identity in preflight", ctx do
    sirius_shaped_identity!(ctx.base)
    _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    File.write!(Path.join(ctx.dir, "dirty.md"), "operator work")

    assert_raise ArgumentError, ~r/clean identity worktree/, fn ->
      RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    end
  end

  test "an open relearn merge passes preflight only on a deferred base", ctx do
    sirius_shaped_identity!(ctx.base)
    merge_head = Path.join(ctx.dir, ".git/MERGE_HEAD")
    File.write!(merge_head, git!(ctx.dir, ["rev-parse", "main"]) <> "\n")

    assert_raise ArgumentError, ~r/relearn merge is in progress/, fn ->
      RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    end

    File.rm!(merge_head)
    _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    File.write!(merge_head, git!(ctx.dir, ["rev-parse", "main"]) <> "\n")
    assert :ok = RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
  end

  # Only flat learned law is released. A kungfu-scoped statute that shares a
  # short name with a released flat statute (as uncle-enzo's git-safety
  # statutes do on Sirius) keeps its owner, qualified name and scope.
  test "kungfu-scoped law keeps its bundle scope in the legacy-flat view", ctx do
    sirius_shaped_identity!(ctx.base)
    guard_bundle!(ctx.dir, "guard", @learned_statute)
    commit!(ctx.dir)
    _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    Gateway.load_law!(%{base_dir: ctx.base, db: ctx.db})
    statutes = Rails.statutes()

    assert %{archetypes: ["*"], text: "Never discard another agent's work."} =
             Enum.find(statutes, &(&1.name == @learned_statute))

    assert %{archetypes: ["guard.watcher"], text: "Guard copy."} =
             Enum.find(statutes, &(&1.name == "guard.#{@learned_statute}"))
  end

  test "a damaged migration marker refuses boot before schema work", ctx do
    {base, db} = admitted_base!(ctx.base, ensure_schema: false)
    sirius_shaped_identity!(base)
    marker = Path.join(base, "build-owner.json")

    :ok =
      DB.execute(db, """
      CREATE TABLE rail_scope_migrations (
        migrationId TEXT PRIMARY KEY,
        reportJson  TEXT NOT NULL,
        completedAt INTEGER NOT NULL
      )
      """)

    for {id, report, exception, refusal} <- [
          {"rail-scope-v1", "{}", ArgumentError, ~r/invalid rail scoping migration completion/},
          {"rail-scope-v1-identity-deferred", "not json", JSON.DecodeError, ~r/./}
        ] do
      {:ok, _} = DB.query(db, "DELETE FROM rail_scope_migrations")

      {:ok, _} =
        DB.query(db, "INSERT INTO rail_scope_migrations VALUES(?1,?2,1)", [id, report])

      assert_raise exception, refusal, fn ->
        Gateway.prepare_store_and_law!(%{base_dir: base, db: db})
      end

      refute File.exists?(marker)
    end
  end

  test "a deferred identity whose published law cannot be planned refuses in preflight", ctx do
    sirius_shaped_identity!(ctx.base)
    _ = RailScopeMigration.first_boot!(ctx.base, ctx.db)

    File.write!(
      Path.join(ctx.dir, ".git/MERGE_HEAD"),
      git!(ctx.dir, ["rev-parse", "main"]) <> "\n"
    )

    git!(ctx.dir, ["update-ref", "-d", "refs/heads/tightbeam/upstream"])

    assert_raise ArgumentError, ~r/tightbeam\/upstream/, fn ->
      RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    end
  end

  test "a database born with its identity refuses a dirty identity before schema work", ctx do
    {base, db} = admitted_base!(ctx.base, ensure_schema: false)
    Tightbeam.FirstRunTour.init_identity!(base, db)
    File.write!(Path.join(base, "identity/dirty.md"), "operator work")

    assert_raise ArgumentError, ~r/clean identity worktree/, fn ->
      Gateway.prepare_store_and_law!(%{base_dir: base, db: db})
    end

    refute File.exists?(Path.join(base, "build-owner.json"))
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

  test "a fresh identity completes without identity writes", ctx do
    assert :initialized = Identity.init!(ctx.base)
    before = snapshot(ctx.dir)

    # A current neutral seed needs no conversion, so nothing is deferred.
    assert %{"status" => "complete"} = report = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    refute RailScopeMigration.identity_deferred?(ctx.db)
    assert snapshot(ctx.dir) == before

    # Once complete, boot reads no deferral, so preflight ignores a damaged one.
    {:ok, _} =
      DB.query(
        ctx.db,
        "INSERT INTO rail_scope_migrations VALUES('rail-scope-v1-identity-deferred','not json',1)"
      )

    assert :ok = RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    assert RailScopeMigration.first_boot!(ctx.base, ctx.db) == report

    # Nor does it re-check the identity: a completed base boots as stock does.
    File.write!(Path.join(ctx.dir, "dirty.md"), "operator work")
    assert :ok = RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    assert RailScopeMigration.first_boot!(ctx.base, ctx.db) == report
  end

  # Provisioning reads identity status on every boot. A stale cached stat must
  # not make that read rewrite the index.
  test "identity status leaves a stale index unwritten", ctx do
    sirius_shaped_identity!(ctx.base)
    File.touch!(Path.join(ctx.dir, "rails/po-display.toml"), System.os_time(:second) - 3600)
    before = snapshot(ctx.dir)

    assert %{state: :ready, conflicting_paths: []} = Identity.status(ctx.base)
    assert snapshot(ctx.dir) == before
  end

  # A real relearn conflict leaves the index dirty. A deferred base keeps
  # serving tightbeam/live and does not re-plan main while the merge is open.
  test "a conflicted relearn merge on a deferred base boots and keeps serving live", ctx do
    sirius_shaped_identity!(ctx.base)
    deferred = RailScopeMigration.first_boot!(ctx.base, ctx.db)
    git!(ctx.dir, ["branch", "side", "main"])

    po = Path.join(ctx.dir, "rails/po-display.toml")
    File.write!(po, String.replace(File.read!(po), "Organization statute.", "Main edit."))
    commit!(ctx.dir)

    git!(ctx.dir, ["checkout", "-q", "side"])
    File.write!(po, String.replace(File.read!(po), "Organization statute.", "Side edit."))
    git!(ctx.dir, ["commit", "-qam", "side edit"])
    git!(ctx.dir, ["checkout", "-q", "main"])

    assert {_out, 1} =
             System.cmd("git", ["merge", "side"],
               cd: ctx.dir,
               env: git_env(),
               stderr_to_stdout: true
             )

    assert File.regular?(Path.join(ctx.dir, ".git/MERGE_HEAD"))
    refute git!(ctx.dir, ["--no-optional-locks", "status", "--porcelain"]) == ""

    assert :ok = RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)

    assert %{"status" => "identity-deferred", "source_revision" => revision} =
             RailScopeMigration.first_boot!(ctx.base, ctx.db)

    assert revision == deferred["source_revision"]

    Gateway.load_law!(%{base_dir: ctx.base, db: ctx.db})
    statutes = Rails.statutes()

    assert %{text: "Main edit.", archetypes: ["*"]} =
             Enum.find(statutes, &(&1.name == @org_statute))

    assert %{archetypes: ["*"]} = Enum.find(statutes, &(&1.name == @learned_statute))
  end

  # Sirius holds live rail_remedy_episodes naming flat learned rules. Law keeps
  # serving those bare names, so the deferred first boot leaves the rows bare;
  # the official conversion would qualify them.
  test "a deferred first boot leaves rail state naming flat learned law bare", ctx do
    sirius_shaped_identity!(ctx.base)

    {:ok, _} =
      DB.query(
        ctx.db,
        "INSERT INTO rail_remedy_episodes(statute,subject,status,occurrence,rewakeCount,claimToken,openedAt) VALUES(?1,'subject-1','live',1,0,'claim-1',1)",
        [@learned_rule]
      )

    assert %{"status" => "identity-deferred"} = RailScopeMigration.first_boot!(ctx.base, ctx.db)

    assert {:ok, [[@learned_rule]]} =
             DB.query(
               ctx.db,
               "SELECT statute FROM rail_remedy_episodes WHERE subject='subject-1'"
             )

    assert RailScopeMigration.plan!(ctx.base).rail_map[@learned_rule] ==
             "#{@bundle}.#{@learned_rule}"
  end

  # A flat learned rule comparing a foreign archetype stops only in the
  # official view. Boot defers in the legacy-flat view, so preflight plans in
  # that view too, with and without an open merge.
  test "preflight plans in the view that first boot uses", ctx do
    sirius_shaped_identity!(ctx.base)
    official_only_stop!(ctx.dir)
    assert RailScopeMigration.plan!(ctx.base).stops != []

    assert :ok = RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
    assert %{"status" => "identity-deferred"} = RailScopeMigration.first_boot!(ctx.base, ctx.db)

    File.write!(
      Path.join(ctx.dir, ".git/MERGE_HEAD"),
      git!(ctx.dir, ["rev-parse", "main"]) <> "\n"
    )

    assert :ok = RailScopeMigration.first_boot_preflight!(ctx.base, ctx.db)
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

  # A kungfu bundle declaring one statute per short name, scoped to its own
  # archetype.
  defp guard_bundle!(dir, bundle, shorts) do
    root = Path.join(dir, "kungfu/#{bundle}")
    File.mkdir_p!(Path.join(root, "rails"))
    File.mkdir_p!(Path.join(root, "archetypes"))

    File.write!(Path.join(root, "manifest.toml"), """
    name = "#{bundle}"
    purpose = "Fixture #{bundle} practice."
    root_archetype = "#{bundle}.watcher"
    """)

    File.write!(
      Path.join(root, "archetypes/watcher.toml"),
      ~s(name = "watcher"\nskills = []\nwhere = ["*"]\n)
    )

    File.write!(
      Path.join(root, "rails/guard.toml"),
      Enum.map_join(List.wrap(shorts), "\n", fn short ->
        """
        [[statute]]
        name = "#{short}"
        archetypes = ["#{bundle}.watcher"]
        on = "tool-call"
        tool = "Bash"
        action = "git-reset-hard"
        text = "Guard copy."
        """
      end)
    )

    paths = [
      "kungfu/#{bundle}/archetypes/watcher.toml",
      "kungfu/#{bundle}/manifest.toml",
      "kungfu/#{bundle}/rails/guard.toml"
    ]

    File.write!(
      Path.join(root, "installed.toml"),
      "name = \"#{bundle}\"\npaths = #{inspect(paths)}\n"
    )
  end

  # Active rows of each kind the row pass reads, each naming `name` bare.
  defp insert_rows_naming!(db, name) do
    Enum.each(@row_families, &insert_row_naming!(db, &1, name))
    rows_naming(db)
  end

  defp insert_row_naming!(db, family, name) do
    {sql, args} = row_insert(family, name)
    {:ok, _} = DB.query(db, sql, args)
  end

  defp row_insert("waiver", name),
    do:
      {"INSERT INTO escalation_waivers(id,raiserId,statuteName,grantedBy,grantedAt) VALUES('ew-'||?1,'session:s1',?1,'user:george',1)",
       [name]}

  defp row_insert("remedy", name),
    do:
      {"INSERT INTO rail_remedy_episodes(statute,subject,status,occurrence,rewakeCount,claimToken,openedAt) VALUES(?1,'subject-'||?1,'live',1,0,'claim',1)",
       [name]}

  defp row_insert("recurrence-episode", name),
    do:
      {"INSERT INTO recurrence_suppression_episodes(statute,targetSession,subject,fingerprintDigest,generation,openedEvidenceSequence,openedOccurrenceSequence) VALUES(?1,'s1','subject','fp',1,1,1)",
       [name]}

  defp row_insert("recurrence-delivery", name),
    do:
      {"INSERT INTO recurrence_suppression_deliveries(statute,subject,receiptId,dispatchKey,state) VALUES(?1,'subject','r1','dk-'||?1,'pending')",
       [name]}

  defp row_insert("recurrence-observation", name),
    do:
      {"INSERT INTO recurrence_suppression_fact_observations(statute,targetSession,subject,fingerprintDigest,generation,phase,signature,matched) VALUES(?1,'s1','subject','fp',1,'recovered','sig',1)",
       [name]}

  defp row_insert("recurrence-receipt", name),
    do:
      {"INSERT INTO recurrence_suppression_receipts(statute,targetSession,subject,fingerprintDigest,generation,receiptId,outcome) VALUES(?1,'s1','subject','fp',1,'r1','ok')",
       [name]}

  defp row_insert("recurrence-event", name),
    do:
      {"INSERT INTO recurrence_suppression_events(ts,outcome,statute,subject,generation,suppressedCount,cause,principal) VALUES(1,'ok',?1,'subject',1,0,'cause','principal')",
       [name]}

  defp row_insert("wake-delivery", name),
    do:
      {"INSERT INTO wakes(wakeId,sessionKey,origin,prompt,dueAt,createdAt,state,deliveryRule) VALUES('wd-'||?1,'s1','process:fixture','p',1,1,'pending',?1)",
       [name]}

  defp row_insert("wake-policy", name),
    do:
      {"INSERT INTO wakes(wakeId,sessionKey,origin,prompt,dueAt,createdAt,state,selectedPolicyName) VALUES('wp-'||?1,'s1','process:fixture','p',1,1,'pending',?1)",
       [name]}

  defp row_insert("wake-origin", name),
    do:
      {"INSERT INTO wakes(wakeId,sessionKey,origin,prompt,dueAt,createdAt,state) VALUES('wo-'||?1,'s1','remedy:'||?1,'p',1,1,'pending')",
       [name]}

  defp row_insert("decision-request", name),
    do:
      {"INSERT INTO decision_requests(id,kind,raiserId,ownerUserId,raisedAt,deadlineAt,statuteName,actionKey,question,context,status) VALUES('dr-'||?1,'statute','session:s1','user:george',1,2,?1,'action','q','c','open')",
       [name]}

  @row_tables [
    {"escalation_waivers", "statuteName"},
    {"rail_remedy_episodes", "statute"},
    {"recurrence_suppression_episodes", "statute"},
    {"recurrence_suppression_deliveries", "statute"},
    {"recurrence_suppression_fact_observations", "statute"},
    {"recurrence_suppression_receipts", "statute"},
    {"recurrence_suppression_events", "statute"},
    {"wakes", "deliveryRule,selectedPolicyName,origin"},
    {"decision_requests", "statuteName"}
  ]

  defp rows_naming(db) do
    for {table, columns} <- @row_tables do
      {:ok, rows} = DB.query(db, "SELECT #{columns} FROM #{table} ORDER BY rowid")
      {table, rows}
    end
  end

  defp clear_rows!(db) do
    for {table, _columns} <- @row_tables, do: {:ok, _} = DB.query(db, "DELETE FROM #{table}")
  end

  # A flat rule learned by the bundle that compares a foreign archetype: the
  # official view stops on it, the legacy-flat view serves it to everyone.
  defp official_only_stop!(dir) do
    File.write!(Path.join(dir, "rules/foreign.toml"), """
    [[rule]]
    name = "no-reviewer-spawn"
    verb = "spawn"
    text = "Fixture foreign comparison."
    deny_when = [{ fact = "spawn.archetype", op = "eq", value = "reviewer-code" }]
    """)

    receipt = Path.join(dir, "kungfu/#{@bundle}/installed.toml")

    File.write!(
      receipt,
      String.replace(
        File.read!(receipt),
        ~s("rules/delivery.toml"),
        ~s("rules/delivery.toml", "rules/foreign.toml")
      )
    )

    commit!(dir)
  end

  defp assert_served_as_written!(written) do
    statute = Enum.find(Rails.statutes(), &(&1.name == written["name"]))
    assert %{archetypes: ["*"]} = statute

    for {key, value} <- Map.delete(written, "archetypes") do
      served =
        case Map.fetch!(statute, String.to_existing_atom(key)) do
          atom when is_atom(atom) and not is_nil(atom) ->
            atom |> Atom.to_string() |> String.replace("_", "-")

          other ->
            other
        end

      assert served == value, "#{written["name"]} serves #{key} = #{inspect(served)}"
    end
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

  # Identity refs, worktree status, the index and every worktree file's bytes.
  # The status read takes no optional lock, so it cannot refresh the index.
  defp snapshot(dir) do
    files =
      for path <- Path.wildcard(Path.join(dir, "**/*")),
          File.regular?(path),
          do: {path, File.read!(path)}

    {Enum.map(@refs, &git!(dir, ["rev-parse", &1])),
     git!(dir, ["--no-optional-locks", "status", "--porcelain"]),
     File.read!(Path.join(dir, ".git/index")), files}
  end

  defp commit!(dir) do
    git!(dir, ["add", "-A"])
    git!(dir, ["commit", "-m", "fixture: Sirius-shaped 0.1.16 identity"])
    git!(dir, ["update-ref", "refs/heads/tightbeam/live", git!(dir, ["rev-parse", "main"])])
  end

  defp git_env do
    [
      {"GIT_AUTHOR_NAME", "Tightbeam Fixture"},
      {"GIT_AUTHOR_EMAIL", "fixture@tightbeam.local"},
      {"GIT_COMMITTER_NAME", "Tightbeam Fixture"},
      {"GIT_COMMITTER_EMAIL", "fixture@tightbeam.local"}
    ]
  end

  defp git!(dir, args) do
    case System.cmd("git", args, cd: dir, env: git_env(), stderr_to_stdout: true) do
      {output, 0} -> String.trim(output)
      {output, status} -> raise "git #{Enum.join(args, " ")} failed (#{status}): #{output}"
    end
  end
end
