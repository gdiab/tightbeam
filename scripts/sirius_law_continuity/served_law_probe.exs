# Sirius law continuity: one build's boot effect on a copy of an installed
# identity, and the law it then serves. served_law_preflight.sh runs this in
# each build tree with `MIX_ENV=test mix run --no-start <this file>`.
#
# Environment (all required):
#   BASE      scratch base directory; BASE/identity is a private copy that this
#             probe may write (it records whether boot did)
#   DEFERRAL  file holding the installed rail-scope-v1-identity-deferred reportJson
#   ROLES     file listing archetypes to report, one per line
#   OUT       path of the JSON this probe writes
#
# It uses an in-memory database and opens no port. The steps are the gateway's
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

base = System.fetch_env!("BASE")
deferral = System.fetch_env!("DEFERRAL")
roles_file = System.fetch_env!("ROLES")
out = System.fetch_env!("OUT")
dir = Path.join(base, "identity")

git = fn args ->
  {output, 0} = System.cmd("git", ["--no-optional-locks" | args], cd: dir)
  String.trim(output)
end

sha = fn bytes -> :crypto.hash(:sha256, bytes) |> Base.encode16(case: :lower) end

identity_snapshot = fn ->
  files =
    for path <- Path.wildcard(Path.join(dir, "**/*"), match_dot: true),
        not String.contains?(path, "/.git/"),
        File.regular?(path),
        into: %{},
        do: {Path.relative_to(path, dir), sha.(File.read!(path))}

  %{
    "refs" => git.(["for-each-ref", "--format=%(refname) %(objectname)"]),
    "status" => git.(["status", "--porcelain"]),
    "index_sha256" => sha.(File.read!(Path.join(dir, ".git/index"))),
    "worktree_sha256" => sha.(:erlang.term_to_binary(Enum.sort(files))),
    "file_count" => map_size(files)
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

entries =
  Enum.map(Rails.statutes(), &{"statute", &1}) ++
    Enum.map(snapshot.rules, &{"rule", &1}) ++
    Enum.map(snapshot.policies, &{"policy", &1}) ++
    Enum.map(Map.get(snapshot, :reactions, []), &{"reaction", &1})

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
    {to_string(harness),
     try do
       norm.(Rails.hook_settings(harness))
     rescue
       error -> "error: " <> Exception.message(error)
     end}
  end)

plan = RailScopeMigration.plan!(base, nil, live_revision, law_view: :legacy_flat)
ambiguous = fn map -> for {name, :ambiguous} <- map, do: name end
status = Rules.status()
{:ok, markers} = DB.query(db, "SELECT migrationId FROM rail_scope_migrations ORDER BY 1")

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
  "per_role" => per_role,
  "scope_sidecar" => Map.new(roles, &{&1, Rails.session_scope_content(&1)}),
  "hooks" => hooks,
  "archetypes" =>
    Map.new(Archetypes.all(), fn {name, archetype} -> {name, fields.(archetype)} end),
  "unavailable_verbs" =>
    status.unavailable_verbs
    |> Enum.map(&norm.(Map.take(&1, [:name, :verb, :reason])))
    |> Enum.sort(),
  "skipped_policies" => length(status.skipped_policies),
  "ambiguous_rails" => plan.rail_map |> ambiguous.() |> Enum.sort(),
  "ambiguous_archetypes" => plan.name_map |> ambiguous.() |> Enum.sort()
}

File.write!(out, JSON.encode!(result))
IO.puts("served_law_probe: wrote #{out} (#{map_size(result["entries"])} entries)")
