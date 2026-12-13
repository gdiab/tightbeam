defmodule Tightbeam.CredentialHealthContractTest do
  @moduledoc """
  Pins the `tightbeam credential-health` surface that a fixed external reader
  parses (Frame's FR-2 probe): the exact stdout line, the exit codes, the
  `default` endpoint source and the loopback-only endpoint, as shipped in the
  0.1.16 build (source 0f4acff6).

  The router here gets the deps the gateway composes for it (`base_dir` and
  `cli_token`, no precomputed instance), so the instance a client sees is the one
  production derives.
  """
  use Tightbeam.TestCase, async: false

  alias Tightbeam.{CliCompatibility, ConnRegistry, DB, Devices, Model, Org}
  alias Tightbeam.Wire.Router

  @cli Path.expand("../cli/target/release/tightbeam", __DIR__)
  @org_token "QH7T2W9X4M6R8P3K"
  @usage "usage: tightbeam credential-health [--expect-instance <id>]\n"

  setup do
    root =
      Path.join(
        System.tmp_dir!(),
        "tightbeam-credential-health-contract-#{System.unique_integer([:positive])}"
      )

    home = Path.join(root, "home")
    cwd = Path.join(root, "work")
    base = Path.join(home, ".tightbeam")
    File.mkdir_p!(base)
    File.mkdir_p!(cwd)
    on_exit(fn -> File.rm_rf!(root) end)

    suffix = System.unique_integer([:positive])
    db = String.to_atom("credential_health_contract_db_#{suffix}")
    start_supervised!({DB, path: ":memory:", name: db})
    ensure_all_schemas(db)
    Devices.add_user(db, "contract-owner", true)

    retired =
      Org.create(db, %{
        session_key: "contract-retired",
        display_name: "contract-retired",
        owner_user_id: "contract-owner",
        origin: "user:contract-owner",
        archetype: "default",
        host: "testhost",
        harness: "claude",
        provider: "anthropic",
        model: Model.new("fable")
      })

    assert %{state: "retired"} =
             Org.retire(db, retired.session_key, "user:contract-owner", 1_000)

    gateway = gateway(db, base)

    File.write!(
      Path.join(base, "gateway.json"),
      JSON.encode!(%{port: gateway.port, cliToken: @org_token})
    )

    %{
      root: root,
      home: home,
      cwd: cwd,
      base: base,
      db: db,
      port: gateway.port,
      retired: retired,
      instance: Tightbeam.CredentialHealth.instance(base)
    }
  end

  describe "FR-2 accepted shape" do
    test "default discovery prints exactly one canonical JSON line and exits 0", ctx do
      for args <- [[], ["--expect-instance", ctx.instance["id"]]] do
        result = invoke(ctx, args)

        assert result.status == 0
        assert result.stderr == ""
        assert result.stdout == expected_line(ctx, "ok")

        # The reader's own acceptance, field by field.
        assert [line] = String.split(result.stdout, "\n", trim: true)
        json = JSON.decode!(line)

        assert json |> Map.keys() |> Enum.sort() ==
                 ~w(endpoint endpointSource instance result version)

        assert json["result"] == "ok"
        assert json["endpointSource"] == "default"
        assert json["endpoint"] == %{"host" => "127.0.0.1", "port" => ctx.port}
        assert json["instance"]["id"] == ctx.instance["id"]
        assert json["version"] == CliCompatibility.required_version()
      end
    end

    # Frame's runner: argv [client, credential-health, --expect-instance, id], a constructed
    # environment of PATH, LANG=C and HOME only, cwd /, stdin closed, stderr discarded. Its
    # checks follow, in its order.
    test "the FR-2 invocation from / in a constructed environment passes the reader's checks",
         ctx do
      refute File.exists?("/.tightbeam-session")

      {stdout, status} =
        System.cmd(
          "/usr/bin/env",
          [
            "-i",
            "PATH=/usr/bin:/bin",
            "LANG=C",
            "HOME=#{ctx.home}",
            @cli,
            "credential-health",
            "--expect-instance",
            ctx.instance["id"]
          ],
          cd: "/"
        )

      assert status == 0
      line = if String.ends_with?(stdout, "\n"), do: binary_part(stdout, 0, byte_size(stdout) - 1)
      refute is_nil(line) or String.contains?(line, "\n")
      doc = JSON.decode!(line)

      assert MapSet.new(Map.keys(doc)) ==
               MapSet.new(~w(result endpoint endpointSource instance version))

      assert doc["result"] == "ok"
      assert doc["endpointSource"] == "default"
      assert MapSet.new(Map.keys(doc["endpoint"])) == MapSet.new(~w(host port))
      assert doc["endpoint"]["host"] in ["127.0.0.1", "::1"]
      assert is_integer(doc["endpoint"]["port"])
      assert doc["instance"]["id"] == ctx.instance["id"]
      assert is_binary(doc["version"]) and doc["version"] != ""
      # FR-4 normalizes a strict semver and refuses anything that does not parse.
      assert {:ok, %Version{}} = Version.parse(doc["version"])
      # Exactly one occurrence of each key: the reader refuses duplicate keys.
      for key <- ~w(result endpoint endpointSource instance version) do
        assert length(String.split(line, ~s("#{key}":))) == 2
      end

      assert stdout == expected_line(ctx, "ok")
    end

    test "the instance id is the digest of the canonical base dir and the host is the local host",
         ctx do
      canonical = Tightbeam.LiveBaseAdmission.canonical!(ctx.base)

      assert ctx.instance == %{
               "id" =>
                 :crypto.hash(:sha256, "tightbeam-instance-v1\n" <> canonical)
                 |> Base.encode16(case: :lower),
               "host" => "testhost"
             }
    end
  end

  describe "FR-2 refused shapes keep their exact bytes and exit 1" do
    test "an explicit instance that differs is instance_mismatch", ctx do
      result = invoke(ctx, ["--expect-instance", String.duplicate("0", 64)])
      assert result.status == 1
      assert result.stderr == ""
      assert result.stdout == expected_line(ctx, "instance_mismatch")
    end

    test "the implicit binding still applies when --expect-instance matches the answer", ctx do
      other = %{"id" => String.duplicate("b", 64), "host" => "testhost"}

      port =
        fixed_body_server(
          JSON.encode!(%{
            schemaVersion: 1,
            result: "ok",
            instance: other,
            version: CliCompatibility.required_version()
          })
        )

      File.write!(
        Path.join(ctx.base, "gateway.json"),
        JSON.encode!(%{port: port, cliToken: @org_token})
      )

      result = invoke(ctx, ["--expect-instance", other["id"]])
      assert result.status == 1
      assert JSON.decode!(result.stdout)["result"] == "instance_mismatch"
      assert JSON.decode!(result.stdout)["instance"] == other
    end

    test "a gateway.json that names another gateway is an implicit instance_mismatch", ctx do
      other_base = Path.join(ctx.root, "other-gateway")
      File.mkdir_p!(other_base)
      other = Tightbeam.CredentialHealth.instance(other_base)
      refute other["id"] == ctx.instance["id"]

      File.write!(
        Path.join(ctx.base, "gateway.json"),
        JSON.encode!(%{port: gateway(nil, other_base).port, cliToken: @org_token})
      )

      result = invoke(ctx, [])
      assert result.status == 1
      assert JSON.decode!(result.stdout)["result"] == "instance_mismatch"
      assert JSON.decode!(result.stdout)["instance"] == other
    end

    test "a retired session credential is revoked; an unknown one is auth_failed", ctx do
      for {token, class} <- [
            {ctx.retired.cli_token, "revoked"},
            {"UNKNOWN_CONTRACT_TOKEN_9Z", "auth_failed"}
          ] do
        File.write!(
          Path.join(ctx.base, "gateway.json"),
          JSON.encode!(%{port: ctx.port, cliToken: token})
        )

        result = invoke(ctx, [])
        assert result.status == 1
        assert result.stderr == ""
        assert result.stdout == expected_line(ctx, class)
        refute result.stdout =~ token
      end
    end

    test "no gateway.json is unavailable with null server fields and no endpoint", ctx do
      File.rm!(Path.join(ctx.base, "gateway.json"))
      result = invoke(ctx, [])
      assert result.status == 1
      assert result.stderr == ""

      assert result.stdout ==
               ~s({"endpoint":null,"endpointSource":"default","instance":null,"result":"unavailable","version":null}\n)
    end

    test "an endpoint that refuses the connection is unavailable with the endpoint kept", ctx do
      port = unused_loopback_port()

      File.write!(
        Path.join(ctx.base, "gateway.json"),
        JSON.encode!(%{port: port, cliToken: @org_token})
      )

      result = invoke(ctx, [])
      assert result.status == 1
      assert result.stderr == ""

      assert result.stdout ==
               ~s({"endpoint":{"host":"127.0.0.1","port":#{port}},"endpointSource":"default",) <>
                 ~s("instance":null,"result":"unavailable","version":null}\n)
    end
  end

  describe "source classes are never reported as default" do
    test "an environment selection reports env", ctx do
      result = invoke(ctx, [], TIGHTBEAM_BASE_DIR: ctx.base)
      assert result.status == 0
      assert JSON.decode!(result.stdout)["endpointSource"] == "env"

      result =
        invoke(ctx, [],
          TIGHTBEAM_URL: "http://127.0.0.1:#{ctx.port}",
          TIGHTBEAM_TOKEN: @org_token
        )

      assert JSON.decode!(result.stdout)["endpointSource"] == "env"
    end

    test "a session file above the working directory reports config, even at the root walk",
         ctx do
      File.write!(
        Path.join(ctx.cwd, ".tightbeam-session"),
        JSON.encode!(%{url: "http://127.0.0.1:#{ctx.port}", token: @org_token})
      )

      nested = Path.join(ctx.cwd, "a/b")
      File.mkdir_p!(nested)
      result = invoke(%{ctx | cwd: nested}, [])
      assert JSON.decode!(result.stdout)["endpointSource"] == "config"
    end
  end

  describe "loopback-only endpoints" do
    test "every non-loopback or non-literal endpoint is refused before any contact", ctx do
      # Every non-local host here is never routed (RFC 5737 TEST-NET-1, RFC 6761 .invalid),
      # so a regressed refusal still cannot reach a live host.
      refused = [
        "http://localhost:#{ctx.port}",
        "http://0.0.0.0:#{ctx.port}",
        "http://192.0.2.1:#{ctx.port}",
        "http://[::ffff:127.0.0.1]:#{ctx.port}",
        "http://[::]:#{ctx.port}",
        "http://127.1:#{ctx.port}",
        "http://2130706433:#{ctx.port}",
        "http://127.0.0.1.example.invalid:#{ctx.port}",
        "http://gateway-host.invalid:#{ctx.port}",
        "http://127.0.0.1:#{ctx.port}@192.0.2.1:#{ctx.port}",
        "http://192.0.2.1:#{ctx.port}#@127.0.0.1:#{ctx.port}",
        "ftp://127.0.0.1:#{ctx.port}",
        "127.0.0.1:#{ctx.port}"
      ]

      for url <- refused do
        # From the environment, from a session file, and from gateway.json's url.
        env = invoke(ctx, [], TIGHTBEAM_URL: url, TIGHTBEAM_TOKEN: @org_token)

        File.write!(
          Path.join(ctx.cwd, ".tightbeam-session"),
          JSON.encode!(%{url: url, token: @org_token})
        )

        config = invoke(ctx, [])
        File.rm!(Path.join(ctx.cwd, ".tightbeam-session"))

        File.write!(
          Path.join(ctx.base, "gateway.json"),
          JSON.encode!(%{url: url, cliToken: @org_token})
        )

        default = invoke(ctx, [])

        for {result, source} <- [{env, "env"}, {config, "config"}, {default, "default"}] do
          assert result.status == 1, url
          assert result.stderr == "", url

          assert result.stdout ==
                   ~s({"endpoint":null,"endpointSource":"#{source}","instance":null,"result":"unavailable","version":null}\n),
                 url
        end
      end
    end

    test "loopback literals 127.0.0.1 and ::1 are accepted and normalized", ctx do
      for url <- [
            "http://127.0.0.1:#{ctx.port}/ignored?x=1",
            "ws://user:pw@127.0.0.1:#{ctx.port}"
          ] do
        result = invoke(ctx, [], TIGHTBEAM_URL: url, TIGHTBEAM_TOKEN: @org_token)
        assert result.status == 0, url

        assert JSON.decode!(result.stdout)["endpoint"] == %{
                 "host" => "127.0.0.1",
                 "port" => ctx.port
               }

        refute result.stdout =~ "pw"
      end
    end
  end

  describe "argument grammar" do
    test "anything but no arguments or one non-empty --expect-instance is a usage error, exit 2",
         ctx do
      for args <- [
            ["--help"],
            ["-h"],
            ["--expect-instance"],
            ["--expect-instance", ""],
            ["--expect-instance", "a", "--expect-instance", "b"],
            ["--expect-instance=abc"],
            ["--as-user", "contract-owner"],
            ["extra"]
          ] do
        result = invoke(ctx, args, decode: false)
        assert result.status == 2, inspect(args)
        assert result.stdout == "", inspect(args)
        assert result.stderr == @usage, inspect(args)
      end
    end
  end

  describe "server contract" do
    test "the health body has exactly the four keys and is never cached", ctx do
      {:ok, _apps} = Application.ensure_all_started(:inets)

      {:ok, {{_, 200, _}, headers, body}} =
        :httpc.request(
          :get,
          {~c"http://127.0.0.1:#{ctx.port}/agent/credential-health",
           [{~c"authorization", ~c"Bearer #{@org_token}"}]},
          [],
          body_format: :binary
        )

      assert JSON.decode!(body) == %{
               "schemaVersion" => 1,
               "result" => "ok",
               "instance" => ctx.instance,
               "version" => CliCompatibility.required_version()
             }

      assert {~c"cache-control", ~c"no-store"} in headers
      assert {~c"content-type", ~c"application/json; charset=utf-8"} in headers
    end
  end

  describe "instance fixed at start" do
    # 0.1.16 computed the instance once at gateway boot. A host-name change after the
    # router starts must not change what it reports.
    test "the instance is derived when the router starts, not per request", ctx do
      previous = Application.get_env(:tightbeam, :local_host_name)

      on_exit(fn ->
        if is_nil(previous),
          do: Application.delete_env(:tightbeam, :local_host_name),
          else: Application.put_env(:tightbeam, :local_host_name, previous)
      end)

      registry = :"credential_health_contract_start_#{System.unique_integer([:positive])}"
      start_supervised!({ConnRegistry, name: registry}, id: registry)

      router =
        Router.init(
          db: nil,
          base_dir: ctx.base,
          cli_token: @org_token,
          conn_registry: registry,
          handlers: %{},
          diagnostics_emit: fn _record -> :accepted end
        )

      Application.put_env(:tightbeam, :local_host_name, "renamed-after-start")

      response =
        Plug.Test.conn(:get, "/agent/credential-health")
        |> Plug.Conn.put_req_header("authorization", "Bearer #{@org_token}")
        |> Router.call(router)

      assert response.status == 200
      assert JSON.decode!(response.resp_body)["instance"] == ctx.instance
    end

    test "an instance supplied in the deps is kept, not derived again", ctx do
      supplied = %{"id" => String.duplicate("d", 64), "host" => "supplied-host"}

      router =
        Router.init(
          db: ctx.db,
          base_dir: ctx.base,
          cli_token: @org_token,
          conn_registry: start_registry(),
          handlers: %{},
          diagnostics_emit: fn _record -> :accepted end,
          credential_health_instance: supplied
        )

      assert JSON.decode!(health(router, "Bearer #{@org_token}").resp_body)["instance"] ==
               supplied
    end
  end

  describe "production mount" do
    # Map deps mounted through ListenerLifecycle, as the gateway mounts them, get an
    # instance from the listener's own Router.init when they arrive without one.
    test "the gateway's listener wrapper derives the instance from map deps", ctx do
      registry = start_registry()
      owner = start_supervised!({Tightbeam.ListenerLifecycle, name: nil, emit: fn _ -> :ok end})

      deps = %{
        db: ctx.db,
        base_dir: ctx.base,
        cli_token: @org_token,
        conn_registry: registry,
        handlers: %{},
        diagnostics_emit: fn _record -> :accepted end
      }

      listener =
        start_supervised!(
          Tightbeam.ListenerLifecycle.listener_spec(
            [plug: {Router, deps}, port: 0, ip: {127, 0, 0, 1}, startup_log: false],
            owner
          )
        )

      {:ok, {_bound_ip, port}} = ThousandIsland.listener_info(listener)

      File.write!(
        Path.join(ctx.base, "gateway.json"),
        JSON.encode!(%{port: port, cliToken: @org_token})
      )

      outcome = invoke(ctx, ["--expect-instance", ctx.instance["id"]])
      assert outcome.status == 0
      assert outcome.stdout == expected_line(%{ctx | port: port}, "ok")
    end
  end

  describe "absent credentials" do
    test "a missing or malformed bearer is auth_failed without any session lookup", ctx do
      parent = self()
      registry = :"credential_health_contract_absent_#{System.unique_integer([:positive])}"
      start_supervised!({ConnRegistry, name: registry}, id: registry)

      router =
        Router.init(
          db: nil,
          base_dir: ctx.base,
          cli_token: @org_token,
          conn_registry: registry,
          handlers: %{},
          diagnostics_emit: fn record ->
            send(parent, {:contract_diagnostic, record.event})
            :accepted
          end,
          credential_health_session_lookup: fn _db, _token ->
            send(parent, :contract_session_lookup)
            {:ok, nil}
          end
        )

      for headers <- [
            [],
            [{"authorization", ""}],
            [{"authorization", "Bearer "}],
            [{"authorization", "Basic #{@org_token}"}],
            [{"authorization", "bearer #{@org_token}"}],
            [{"authorization", "Bearer a"}, {"authorization", "Bearer b"}]
          ] do
        conn =
          Enum.reduce(headers, Plug.Test.conn(:get, "/agent/credential-health"), fn {k, v}, c ->
            %{c | req_headers: c.req_headers ++ [{k, v}]}
          end)

        response = Router.call(conn, router)
        assert response.status == 200, inspect(headers)
        assert JSON.decode!(response.resp_body)["result"] == "auth_failed", inspect(headers)
        refute_received :contract_session_lookup, inspect(headers)
        assert_received {:contract_diagnostic, "http_response_terminal"}
        refute_received {:contract_diagnostic, _other}, inspect(headers)
      end
    end
  end

  describe "response size bound" do
    # A body the client would otherwise accept, padded with JSON whitespace: 4096 bytes is
    # read and validated, 4097 is refused before validation.
    test "the client accepts a valid body of exactly 4096 bytes and refuses 4097", ctx do
      body =
        JSON.encode!(%{
          schemaVersion: 1,
          result: "ok",
          instance: ctx.instance,
          version: CliCompatibility.required_version()
        })

      for {size, status, result} <- [{4_096, 0, "ok"}, {4_097, 1, "unavailable"}] do
        padded = body <> String.duplicate(" ", size - byte_size(body))
        assert byte_size(padded) == size
        port = fixed_body_server(padded)

        File.write!(
          Path.join(ctx.base, "gateway.json"),
          JSON.encode!(%{port: port, cliToken: @org_token})
        )

        outcome = invoke(ctx, [])
        assert outcome.status == status, "#{size} bytes"
        assert JSON.decode!(outcome.stdout)["result"] == result, "#{size} bytes"
      end
    end
  end

  describe "server body schema and field bounds" do
    test "only schemaVersion 1 with bounded printable host and version is accepted", ctx do
      body = fn fields ->
        %{
          "schemaVersion" => 1,
          "result" => "ok",
          "instance" => ctx.instance,
          "version" => CliCompatibility.required_version()
        }
        |> Map.merge(fields)
        |> JSON.encode!()
      end

      host = fn length ->
        %{"instance" => %{ctx.instance | "host" => String.duplicate("h", length)}}
      end

      cases = [
        {body.(%{}), "ok"},
        {body.(host.(255)), "ok"},
        {body.(%{"version" => String.duplicate("9", 64)}), "ok"},
        {body.(%{"schemaVersion" => 2}), "unavailable"},
        {body.(%{"schemaVersion" => "1"}), "unavailable"},
        {body.(%{"schemaVersion" => 1.0}), "unavailable"},
        {body.(host.(256)), "unavailable"},
        {body.(host.(0)), "unavailable"},
        {body.(%{"version" => String.duplicate("9", 65)}), "unavailable"},
        {body.(%{"version" => ""}), "unavailable"},
        {body.(%{"version" => "0.1.17\u00e9"}), "unavailable"},
        {body.(%{"instance" => %{ctx.instance | "host" => "a\u0007b"}}), "unavailable"},
        {body.(%{
           "instance" => %{ctx.instance | "id" => String.slice(ctx.instance["id"], 1..-1//1)}
         }), "unavailable"},
        {body.(%{"instance" => %{ctx.instance | "id" => ctx.instance["id"] <> "0"}}),
         "unavailable"},
        {body.(%{"instance" => %{ctx.instance | "id" => String.upcase(ctx.instance["id"])}}),
         "unavailable"}
      ]

      for {encoded, expected} <- cases do
        port = fixed_body_server(encoded)

        File.write!(
          Path.join(ctx.base, "gateway.json"),
          JSON.encode!(%{port: port, cliToken: @org_token})
        )

        outcome = invoke(ctx, [])
        assert JSON.decode!(outcome.stdout)["result"] == expected, encoded
        assert outcome.status == if(expected == "ok", do: 0, else: 1), encoded
      end
    end
  end

  describe "server classes the client does not know" do
    test "a result outside ok, auth_failed and revoked is unavailable with null server fields",
         ctx do
      for result <- ["weird", "OK", "unavailable", "instance_mismatch", ""] do
        body =
          JSON.encode!(%{
            schemaVersion: 1,
            result: result,
            instance: ctx.instance,
            version: CliCompatibility.required_version()
          })

        port = fixed_body_server(body)

        File.write!(
          Path.join(ctx.base, "gateway.json"),
          JSON.encode!(%{port: port, cliToken: @org_token})
        )

        outcome = invoke(ctx, [])
        assert outcome.status == 1, inspect(result)

        assert outcome.stdout ==
                 ~s({"endpoint":{"host":"127.0.0.1","port":#{port}},"endpointSource":"default",) <>
                   ~s("instance":null,"result":"unavailable","version":null}\n),
               inspect(result)
      end
    end
  end

  describe "rate limit" do
    test "the limit is one global window of 60 requests, whatever the bearer", ctx do
      router = router(ctx, ctx.base, start_registry())

      for n <- 1..60 do
        assert health(router, "Bearer UNKNOWN-#{n}").status == 200, "request #{n}"
      end

      for authorization <- ["Bearer UNKNOWN-61", "Bearer #{@org_token}", nil] do
        limited = health(router, authorization)
        assert limited.status == 429, inspect(authorization)
        assert limited.resp_body == ~s({"schemaVersion":1})
        assert Plug.Conn.get_resp_header(limited, "cache-control") == ["no-store"]
      end
    end

    # Every recorded request is placed `age` ms in the past. One second of slack keeps the
    # closed case independent of scheduling delay, so the window is pinned to (59 s, 60 s].
    test "the window is 60 seconds: closed 59 seconds on, open 60.001 seconds on", ctx do
      registry = start_registry()
      router = router(ctx, ctx.base, registry)
      for _ <- 1..60, do: assert(health(router, "Bearer #{@org_token}").status == 200)

      set_rate_window_age(registry, 59_000)
      assert health(router, "Bearer #{@org_token}").status == 429

      set_rate_window_age(registry, 60_001)
      assert health(router, "Bearer #{@org_token}").status == 200
    end

    test "an unreachable rate limiter is 503 with the schema-only body, never cached", ctx do
      missing = :"credential_health_contract_missing_#{System.unique_integer([:positive])}"
      unavailable = health(router(ctx, ctx.base, missing), "Bearer #{@org_token}")
      assert unavailable.status == 503
      assert unavailable.resp_body == ~s({"schemaVersion":1})
      assert Plug.Conn.get_resp_header(unavailable, "cache-control") == ["no-store"]
    end
  end

  describe "exact credential match" do
    test "prefixes and extensions of the organization and session tokens are auth_failed",
         ctx do
      active =
        Org.create(ctx.db, %{
          session_key: "contract-active",
          display_name: "contract-active",
          owner_user_id: "contract-owner",
          origin: "user:contract-owner",
          archetype: "default",
          host: "testhost",
          harness: "claude",
          provider: "anthropic",
          model: Model.new("fable")
        })

      router = router(ctx, ctx.base, start_registry())

      for token <- [@org_token, active.cli_token] do
        assert JSON.decode!(health(router, "Bearer " <> token).resp_body)["result"] == "ok"

        for variant <- [
              String.first(token),
              String.slice(token, 0..-2//1),
              token <> "x"
            ] do
          response = health(router, "Bearer " <> variant)
          assert response.status == 200, variant
          assert JSON.decode!(response.resp_body)["result"] == "auth_failed", variant
        end
      end
    end
  end

  describe "canonical base dir" do
    test "a base dir reached through a symlink binds by its canonical path on both sides",
         ctx do
      link_home = Path.join(ctx.root, "home-link")
      File.ln_s!(ctx.home, link_home)
      configured = Path.join(link_home, ".tightbeam")
      refute instance_digest(configured) == ctx.instance["id"]

      port = gateway(ctx.db, configured).port

      File.write!(
        Path.join(ctx.base, "gateway.json"),
        JSON.encode!(%{port: port, cliToken: @org_token})
      )

      outcome = invoke(ctx, [], HOME: link_home)
      assert outcome.status == 0
      assert outcome.stdout == expected_line(%{ctx | port: port}, "ok")
    end
  end

  describe "discovery fallthrough" do
    # /usr/bin/env sets the variables: an Erlang port drops a variable whose value is "".
    test "a lone or empty TIGHTBEAM_URL or TIGHTBEAM_TOKEN falls through to default", ctx do
      decoy = fixed_body_server("decoy")

      for assign <- [
            [{"TIGHTBEAM_URL", "http://127.0.0.1:#{decoy}"}],
            [{"TIGHTBEAM_URL", "http://127.0.0.1:#{decoy}"}, {"TIGHTBEAM_TOKEN", ""}],
            [{"TIGHTBEAM_URL", ""}, {"TIGHTBEAM_TOKEN", @org_token}],
            [{"TIGHTBEAM_TOKEN", @org_token}]
          ] do
        outcome = invoke(ctx, [], assign: assign)
        assert outcome.status == 0, inspect(assign)
        assert outcome.stdout == expected_line(ctx, "ok"), inspect(assign)
      end
    end

    test "a gateway.json url wins over its port and carries no implicit binding", ctx do
      other = %{"id" => String.duplicate("c", 64), "host" => "other-host"}

      url_port =
        fixed_body_server(
          JSON.encode!(%{
            schemaVersion: 1,
            result: "ok",
            instance: other,
            version: CliCompatibility.required_version()
          })
        )

      File.write!(
        Path.join(ctx.base, "gateway.json"),
        JSON.encode!(%{url: "http://127.0.0.1:#{url_port}", port: ctx.port, cliToken: @org_token})
      )

      outcome = invoke(ctx, [])
      assert outcome.status == 0

      assert outcome.stdout ==
               expected_line(%{ctx | port: url_port, instance: other}, "ok")
    end

    test "a dangling session file stops discovery as config and unavailable", ctx do
      File.ln_s!(Path.join(ctx.root, "absent-session"), Path.join(ctx.cwd, ".tightbeam-session"))
      outcome = invoke(ctx, [])
      assert outcome.status == 1

      assert outcome.stdout ==
               ~s({"endpoint":null,"endpointSource":"config","instance":null,) <>
                 ~s("result":"unavailable","version":null}\n)
    end
  end

  describe "help" do
    test "the command is listed in the CLI help", ctx do
      {help, 0} = System.cmd(@cli, ["--help"], env: [{"HOME", ctx.home}])

      assert help =~
               "  credential-health [--expect-instance <id>]\n" <>
                 "      Check this standard client's discovered credential, loopback endpoint,\n" <>
                 "      gateway instance and required version without application effects.\n"
    end
  end

  defp start_registry do
    registry = :"credential_health_contract_rate_#{System.unique_integer([:positive])}"
    start_supervised!({ConnRegistry, name: registry}, id: registry)
    registry
  end

  defp router(ctx, base_dir, registry) do
    Router.init(
      db: ctx.db,
      base_dir: base_dir,
      cli_token: @org_token,
      conn_registry: registry,
      handlers: %{},
      diagnostics_emit: fn _record -> :accepted end
    )
  end

  defp health(router, authorization) do
    conn = Plug.Test.conn(:get, "/agent/credential-health")

    conn =
      if authorization,
        do: Plug.Conn.put_req_header(conn, "authorization", authorization),
        else: conn

    Router.call(conn, router)
  end

  # Places every recorded request `age` ms before now. The window's cleanup deadline
  # stays in the future so the periodic sweep cannot drop it mid-test.
  defp set_rate_window_age(registry, age) do
    :sys.replace_state(registry, fn state ->
      now = System.monotonic_time(:millisecond)

      windows =
        Map.new(state.rate_windows, fn {key, {timestamps, _expires}} ->
          {key, {Enum.map(timestamps, fn _ -> now - age end), now + 60_000}}
        end)

      %{state | rate_windows: windows}
    end)
  end

  defp instance_digest(path),
    do: :crypto.hash(:sha256, "tightbeam-instance-v1\n" <> path) |> Base.encode16(case: :lower)

  defmodule FixedBody do
    @moduledoc false
    @behaviour Plug

    @impl Plug
    def init(body), do: body

    @impl Plug
    def call(conn, body), do: Plug.Conn.send_resp(conn, 200, body)
  end

  defp fixed_body_server(body) do
    pid =
      start_supervised!(
        {Bandit, plug: {FixedBody, body}, ip: {127, 0, 0, 1}, port: 0, startup_log: false},
        id: make_ref()
      )

    {:ok, {_bound_ip, port}} = ThousandIsland.listener_info(pid)
    port
  end

  defp expected_line(ctx, result) do
    ~s({"endpoint":{"host":"127.0.0.1","port":#{ctx.port}},"endpointSource":"default",) <>
      ~s("instance":{"host":"#{ctx.instance["host"]}","id":"#{ctx.instance["id"]}"},) <>
      ~s("result":"#{result}","version":"#{CliCompatibility.required_version()}"}\n)
  end

  defp gateway(db, base_dir) do
    registry =
      String.to_atom("credential_health_contract_registry_#{System.unique_integer([:positive])}")

    start_supervised!({ConnRegistry, name: registry}, id: registry)

    router =
      Router.init(
        db: db,
        base_dir: base_dir,
        cli_token: @org_token,
        conn_registry: registry,
        handlers: %{},
        diagnostics_emit: fn _record -> :accepted end
      )

    pid =
      start_supervised!(
        {Bandit, plug: {Router, router}, ip: {127, 0, 0, 1}, port: 0, startup_log: false},
        id: make_ref()
      )

    {:ok, {_bound_ip, port}} = ThousandIsland.listener_info(pid)
    %{pid: pid, port: port}
  end

  defp invoke(ctx, args, overrides \\ []) do
    {decode, overrides} = Keyword.pop(overrides, :decode, true)
    {assign, overrides} = Keyword.pop(overrides, :assign, [])

    assign =
      if assign == [],
        do: [],
        else: ["/usr/bin/env" | Enum.map(assign, fn {name, value} -> "#{name}=#{value}" end)]

    env = [
      {"HOME", ctx.home},
      {"TIGHTBEAM_URL", nil},
      {"TIGHTBEAM_TOKEN", nil},
      {"TIGHTBEAM_BASE_DIR", nil},
      {"TIGHTBEAM_HOME", nil}
    ]

    env =
      Enum.reduce(overrides, env, fn {name, value}, env ->
        key = Atom.to_string(name)
        List.keystore(env, key, 0, {key, value})
      end)

    capture = Path.join(ctx.root, "capture-#{System.unique_integer([:positive])}")
    stdout_path = capture <> ".stdout"
    stderr_path = capture <> ".stderr"

    {_shell_output, status} =
      System.cmd(
        "/bin/sh",
        [
          "-c",
          ~S(stdout=$1; stderr=$2; shift 2; exec "$@" >"$stdout" 2>"$stderr"),
          "credential-health-contract",
          stdout_path,
          stderr_path
        ] ++ assign ++ [@cli, "credential-health" | args],
        cd: ctx.cwd,
        env: env
      )

    stdout = File.read!(stdout_path)
    stderr = File.read!(stderr_path)
    File.rm!(stdout_path)
    File.rm!(stderr_path)
    refute stdout <> stderr =~ @org_token
    if decode, do: JSON.decode!(stdout)
    %{status: status, stdout: stdout, stderr: stderr}
  end

  defp unused_loopback_port do
    {:ok, socket} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(socket)
    :ok = :gen_tcp.close(socket)
    port
  end
end
