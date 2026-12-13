# Sirius law continuity: one build's boot effect on a copy of an installed
# identity, and the law it then serves. served_law_preflight.sh runs this in
# each build tree with `MIX_ENV=test mix run --no-start <this file>`.
#
# Environment:
#   BASE          scratch base directory; BASE/identity is a private copy that
#                 this probe may write (it records whether boot did)
#   DEFERRAL      file holding the installed rail-scope-v1-identity-deferred reportJson
#   ROLES         file listing archetypes to report, one per line
#   OUT           path of the JSON this probe writes
#   ROWS_DB_URI   optional SQLite URI of the installed state.db, opened read only.
#                 When set, the rows the first-boot row pass reads are copied
#                 into a second in-memory database and that pass runs again on
#                 them (the "row replay").
#
# It uses in-memory databases and opens no port. The steps are the gateway's
# own: the identity preflight (when the build has one), first boot, law load,
# then the provisioning read of identity status.

alias Tightbeam.{
  AdminProjection,
  Archetypes,
  DB,
  Gateway,
  Identity,
  Rails,
  RailScope,
  Rules,
  Schema
}

alias Tightbeam.Identity.RailScopeMigration
alias Exqlite.Sqlite3

base = System.fetch_env!("BASE")
deferral = System.fetch_env!("DEFERRAL")
roles_file = System.fetch_env!("ROLES")
out = System.fetch_env!("OUT")
rows_db_uri = with "" <- System.get_env("ROWS_DB_URI", ""), do: nil
dir = Path.join(base, "identity")

git = fn args ->
  {output, 0} = System.cmd("git", ["--no-optional-locks" | args], cd: dir)
  String.trim(output)
end

sha = fn bytes -> :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower) end

# Every entry under identity/, .git included, without following links:
# content and mode for files, target for links, presence for directories.
identity_snapshot = fn ->
  entries =
    for path <- Path.wildcard(Path.join(dir, "**/*"), match_dot: true), into: %{} do
      {:ok, stat} = File.lstat(path)

      value =
        case stat.type do
          :regular -> "file #{Integer.to_string(stat.mode, 8)} " <> sha.(File.read!(path))
          :directory -> "dir #{Integer.to_string(stat.mode, 8)}"
          :symlink -> "link " <> to_string(elem(:file.read_link_all(String.to_charlist(path)), 1))
          other -> "other #{other}"
        end

      {Path.relative_to(path, dir), value}
    end

  %{
    "refs" => git.(["for-each-ref", "--format=%(refname) %(objectname)"]),
    "status" => git.(["status", "--porcelain"]),
    "tree_sha256" => sha.(:erlang.term_to_binary(Enum.sort(entries))),
    "entry_count" => map_size(entries)
  }
end

{:ok, db} = DB.start_link(path: ":memory:", name: nil)
:ok = Schema.ensure_all(db)

{:ok, _} =
  DB.query(
    db,
    "INSERT INTO rail_scope_migrations(migrationId,reportJson,completedAt) VALUES('rail-scope-v1-identity-deferred',?1,1)",
    [File.read!(deferral) |> String.trim()]
  )

before = identity_snapshot.()
live_revision = git.(["rev-parse", "tightbeam/live"])
_ = Identity.init!(base)

Code.ensure_loaded!(RailScopeMigration)

preflight =
  if function_exported?(RailScopeMigration, :first_boot_preflight!, 2) do
    :ok = RailScopeMigration.first_boot_preflight!(base, db)
    "ok"
  else
    "absent"
  end

boot = RailScopeMigration.first_boot!(base, db)
verbs = Map.keys(Gateway.handlers(%{db: db, base_dir: base, wake_tick_ms: 60_000}))
_ = Gateway.load_law!(%{base_dir: base, db: db}, verbs)
after_boot = identity_snapshot.()
:ok = AdminProjection.bootstrap_served(db, base)
after_provisioning = identity_snapshot.()

# Every field of every served entry, without the fields that name scratch paths.
norm = fn term ->
  term
  |> inspect(limit: :infinity, printable_limit: :infinity, custom_options: [sort_maps: true])
  |> String.replace(base, "<BASE>")
  |> then(&Regex.replace(~r/\.identity-law-[0-9A-Za-z-]+/, &1, ".identity-law-X"))
end

volatile = [:source, :base_dir, :identity_manifest_sha]

fields = fn law ->
  law
  |> then(&if(is_struct(&1), do: Map.from_struct(&1), else: &1))
  |> Map.drop(volatile)
  |> Map.new(fn {key, value} -> {to_string(key), norm.(value)} end)
end

snapshot = Rules.effective_snapshot()

served = [
  {"statute", Rails.statutes()},
  {"rule", snapshot.rules},
  {"policy", snapshot.policies},
  {"reaction", Map.get(snapshot, :reactions, [])}
]

entries = for {kind, laws} <- served, law <- laws, do: {kind, law}

roles =
  ((File.read!(roles_file) |> String.split("\n", trim: true)) ++ Archetypes.names())
  |> Enum.uniq()
  |> Enum.sort()

per_role =
  Map.new(roles, fn role ->
    {role,
     entries
     |> Enum.filter(fn {_kind, law} -> RailScope.matches_agents?(law.archetypes, [role]) end)
     |> Enum.map(fn {kind, law} -> "#{kind}:#{law.name}" end)
     |> Enum.sort()}
  end)

hooks =
  Map.new([:claude, :codex, :pi, :antigravity, :fixture], fn harness ->
    {to_string(harness), norm.(Rails.hook_settings(harness))}
  end)

plan = RailScopeMigration.plan!(base, nil, live_revision, law_view: :legacy_flat)
ambiguous = fn map -> for {name, :ambiguous} <- map, do: name end
{:ok, markers} = DB.query(db, "SELECT migrationId FROM rail_scope_migrations ORDER BY 1")

# The row replay: the installed rows the row pass reads, on a fresh database,
# with every column the two schemas share except session CLI tokens.
row_replay =
  if rows_db_uri do
    {:ok, src} = Sqlite3.open(rows_db_uri, mode: :readonly)

    query = fn conn, sql ->
      {:ok, statement} = Sqlite3.prepare(conn, sql)
      {:ok, rows} = Sqlite3.fetch_all(conn, statement)
      :ok = Sqlite3.release(conn, statement)
      rows
    end

    {:ok, replay_db} = DB.start_link(path: ":memory:", name: nil)
    :ok = Schema.ensure_all(replay_db)
    excluded = %{"sessions" => ["cliToken"]}

    tables = [
      {"rail_scope_migrations", "1=1"},
      {"org_settings", "key IN ('default-archetype','first-run-tour')"},
      {"sessions", "1=1"},
      {"subtree_guidance_entries", "1=1"},
      {"rail_remedy_episodes", "1=1"},
      {"escalation_waivers", "1=1"},
      {"recurrence_suppression_episodes", "1=1"},
      {"recurrence_suppression_deliveries", "1=1"},
      {"recurrence_suppression_fact_observations", "1=1"},
      {"recurrence_suppression_receipts", "1=1"},
      {"recurrence_suppression_events", "1=1"},
      {"wakes", "state='pending'"},
      {"decision_requests", "kind='statute' AND status='open' AND statuteName IS NOT NULL"}
    ]

    {:ok, _} = DB.query(replay_db, "DELETE FROM rail_scope_migrations")
    {:ok, _} = DB.query(replay_db, "PRAGMA foreign_keys=OFF")
    {:ok, _} = DB.query(replay_db, "PRAGMA ignore_check_constraints=ON")

    imported =
      for {table, where} <- tables, into: %{} do
        {:ok, info} =
          DB.query(
            replay_db,
            "SELECT name,\"notnull\",dflt_value,pk FROM pragma_table_info(?1)",
            [table]
          )

        installed =
          query.(src, "SELECT name FROM pragma_table_info('#{table}')") |> List.flatten()

        skip = Map.get(excluded, table, [])
        columns = for [name | _] <- info, name in installed, name not in skip, do: name

        missing =
          for [name, notnull, default, pk] <- info,
              notnull == 1 or pk > 0,
              is_nil(default),
              name not in columns,
              do: name

        if missing != [],
          do: raise("cannot replay #{table}: missing #{Enum.join(missing, ", ")}")

        rows = query.(src, "SELECT #{Enum.join(columns, ",")} FROM #{table} WHERE #{where}")
        placeholders = Enum.map_join(1..length(columns), ",", &"?#{&1}")

        {:ok, _} =
          DB.transaction(replay_db, fn txn ->
            for row <- rows,
                do:
                  Tightbeam.DB.Txn.q(
                    txn,
                    "INSERT OR REPLACE INTO #{table}(#{Enum.join(columns, ",")}) VALUES(#{placeholders})",
                    row
                  )
          end)

        {table, length(rows)}
      end

    {:ok, _} = DB.query(replay_db, "PRAGMA ignore_check_constraints=OFF")
    :ok = Sqlite3.close(src)

    result =
      try do
        :ok = RailScopeMigration.first_boot_preflight!(base, replay_db)
        report = RailScopeMigration.first_boot!(base, replay_db)

        %{
          "status" => report["status"],
          "deferred" => RailScopeMigration.identity_deferred?(replay_db)
        }
      rescue
        error -> %{"status" => "refused", "error" => Exception.message(error)}
      end

    Map.merge(result, %{"imported" => imported, "identity_after" => identity_snapshot.()})
  end

status = Rules.status()

result = %{
  "preflight" => preflight,
  "boot_status" => boot["status"],
  "identity_deferred" => RailScopeMigration.identity_deferred?(db),
  "rail_scope_markers" => List.flatten(markers),
  "live_revision" => live_revision,
  "identity_before" => before,
  "identity_after_boot" => after_boot,
  "identity_after_provisioning" => after_provisioning,
  "entries" => Map.new(entries, fn {kind, law} -> {"#{kind}:#{law.name}", fields.(law)} end),
  "order" => Map.new(served, fn {kind, laws} -> {kind, Enum.map(laws, & &1.name)} end),
  "per_role" => per_role,
  "scope_sidecar" => Map.new(roles, &{&1, Rails.session_scope_content(&1)}),
  "hooks" => hooks,
  "archetypes" =>
    Map.new(Archetypes.all(), fn {name, archetype} -> {name, fields.(archetype)} end),
  "rule_diagnostics" => norm.(status),
  "unavailable_scopes" => norm.(:persistent_term.get({Rules, :unavailable_verbs}, %{})),
  "ambiguous_rails" => plan.rail_map |> ambiguous.() |> Enum.sort(),
  "ambiguous_archetypes" => plan.name_map |> ambiguous.() |> Enum.sort(),
  "reaction_names" => Enum.sort(plan.reaction_names),
  "row_replay" => row_replay
}

File.write!(out, JSON.encode!(result))
IO.puts("served_law_probe: wrote #{out} (#{map_size(result["entries"])} entries)")
