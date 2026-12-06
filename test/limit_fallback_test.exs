defmodule Tightbeam.LimitFallbackTest do
  use Tightbeam.TestCase, async: false

  alias Tightbeam.{
    Archetypes,
    Assignments,
    DB,
    Gateway,
    LimitFallback,
    Ledger,
    Model,
    Org,
    Projection,
    Rules,
    Schema,
    SessionLane
  }

  @note "model-fallback applied session=holder from=codex/gpt-6-luna/max " <>
          "to=claude/claude-opus-5-5/high readback=claude/claude-opus-5-5/high " <>
          "since=2026-11-17T00:00:00Z trigger=7 class=rate-limit-dead " <>
          "evidence=usageLimitExceeded failed-turn=replayed"

  setup do
    db = :"limit_fallback_db_#{System.unique_integer([:positive])}"
    start_supervised!({DB, path: ":memory:", name: db})
    :ok = Schema.ensure_all(db)

    register_hosts(db, %{
      "lab1" => %{
        ssh: nil,
        base_dir: Application.fetch_env!(:tightbeam, :base_dir),
        cli_bin: nil
      }
    })

    {:ok, _} =
      DB.query(
        db,
        "INSERT INTO users (userId, isAdmin, createdAt) VALUES ('flynn', 0, 1)"
      )

    session!(db, "holder")
    handlers = Gateway.handlers(%{db: db, wake_tick_ms: 1_000})
    Rules.load!(System.tmp_dir!(), Map.keys(handlers))
    %{db: db, handlers: handlers}
  end

  describe "session state" do
    test "the fallback-off marker records actor, time and reason, and clears", ctx do
      refute LimitFallback.restricted?(Org.get(ctx.db, "holder"))

      {:ok, session} =
        DB.transaction(ctx.db, fn txn ->
          LimitFallback.set_restriction_in_txn(txn, "holder", :off, "user:flynn", "claude-only")
        end)

      assert LimitFallback.restricted?(session)
      assert %{by: "user:flynn", reason: "claude-only", at: at} = session.limit_fallback_off
      assert is_integer(at)
      assert Org.get(ctx.db, "holder").limit_fallback_off == session.limit_fallback_off

      {:ok, session} =
        DB.transaction(ctx.db, fn txn ->
          LimitFallback.set_restriction_in_txn(txn, "holder", :on, "user:flynn", nil)
        end)

      refute LimitFallback.restricted?(session)
      refute LimitFallback.restricted?(Org.get(ctx.db, "holder"))
    end

    test "fallback-active carries since, the from tuple and the trigger", ctx do
      from = Model.new("gpt-6-luna", effort: "max")

      {:ok, session} =
        DB.transaction(ctx.db, fn txn ->
          LimitFallback.set_fallback_active_in_txn(txn, "holder", %{
            since: 1_700,
            from: %{harness: "codex", model: from},
            trigger: {:turn, 42}
          })
        end)

      assert LimitFallback.fallback_active?(session)

      assert Org.get(ctx.db, "holder").fallback_active == %{
               since: 1_700,
               from: %{harness: "codex", model: from},
               trigger: "turn:42"
             }

      assert Tightbeam.Wire.Payloads.stream_session(session)["fallbackActive"] == %{
               "since" => 1_700,
               "trigger" => "turn:42",
               "from" => %{
                 "harness" => "codex",
                 "model" => "gpt-6-luna",
                 "effort" => "max",
                 "context" => nil
               }
             }

      {:ok, cleared} =
        DB.transaction(ctx.db, &LimitFallback.clear_fallback_active_in_txn(&1, "holder"))

      refute LimitFallback.fallback_active?(cleared)
      refute Map.has_key?(Tightbeam.Wire.Payloads.stream_session(cleared), "fallbackActive")
    end
  end

  describe "claim hold and outcome" do
    test "one hold and one outcome per trigger; the outcome releases the hold", ctx do
      seq = enqueue!(ctx.db, "holder", "failed turn")

      {:ok, {:held, held}} =
        DB.transaction(ctx.db, &LimitFallback.hold_in_txn(&1, "holder", seq))

      assert %{trigger: {:turn, ^seq}, outcome: nil} = held
      assert LimitFallback.held?(ctx.db, "holder")

      assert {:ok, {:already_held, _}} =
               DB.transaction(ctx.db, &LimitFallback.hold_in_txn(&1, "holder", seq))

      assert {:ok, [%{trigger: {:turn, ^seq}}]} =
               DB.transaction(ctx.db, &LimitFallback.outstanding_holds_in_txn/1)

      assert {:ok, {:recorded, %{outcome: "withheld", reason: "switch-failed:interrupted"}}} =
               DB.transaction(ctx.db, fn txn ->
                 LimitFallback.record_outcome_in_txn(
                   txn,
                   "holder",
                   {:turn, seq},
                   {:withheld, "switch-failed:interrupted"}
                 )
               end)

      refute LimitFallback.held?(ctx.db, "holder")
      assert {:ok, []} = DB.transaction(ctx.db, &LimitFallback.outstanding_holds_in_txn/1)

      # Exactly once: a re-entered evaluation of the same trigger writes nothing.
      assert {:ok, {:duplicate, %{outcome: "withheld"}}} =
               DB.transaction(ctx.db, fn txn ->
                 LimitFallback.record_outcome_in_txn(txn, "holder", {:turn, seq}, :applied)
               end)

      assert {:ok, {:decided, %{outcome: "withheld"}}} =
               DB.transaction(ctx.db, &LimitFallback.hold_in_txn(&1, "holder", seq))

      refute LimitFallback.held?(ctx.db, "holder")

      # An incident trigger (no hold) records its outcome once as well.
      assert {:ok, {:recorded, %{outcome: "applied", held_at: nil}}} =
               DB.transaction(ctx.db, fn txn ->
                 LimitFallback.record_outcome_in_txn(
                   txn,
                   "holder",
                   {:incident, "inc_1"},
                   :applied
                 )
               end)

      assert {:ok, {:duplicate, _}} =
               DB.transaction(ctx.db, fn txn ->
                 LimitFallback.record_outcome_in_txn(
                   txn,
                   "holder",
                   {:incident, "inc_1"},
                   :applied
                 )
               end)
    end

    test "the lane claims nothing while a hold stands and claims once it is released", ctx do
      start_supervised!({Registry, keys: :unique, name: Tightbeam.LaneRegistry})
      task_sup = start_supervised!({Task.Supervisor, name: :limit_fallback_lane_tasks})
      seq = enqueue!(ctx.db, "holder", "queued behind the limit")

      {:ok, {:held, _}} = DB.transaction(ctx.db, &LimitFallback.hold_in_txn(&1, "holder", seq))

      parent = self()

      lane =
        start_supervised!(
          {SessionLane,
           session_key: "holder",
           db: ctx.db,
           task_sup: task_sup,
           runner: fn turn ->
             send(parent, {:claimed, turn.seq})
             {:ok, %{}}
           end}
        )

      # The lane's boot nudge and this nudge are both handled before the call.
      SessionLane.nudge("holder")
      :sys.get_state(lane)
      refute_received {:claimed, _}

      assert {:ok, [["queued"]]} =
               DB.query(ctx.db, "SELECT status FROM turns WHERE seq=?1", [seq])

      {:ok, {:recorded, _}} =
        DB.transaction(ctx.db, fn txn ->
          LimitFallback.record_outcome_in_txn(txn, "holder", {:turn, seq}, {:withheld, "main"})
        end)

      SessionLane.nudge("holder")
      assert_receive {:claimed, ^seq}, 5_000
    end
  end

  test "publishing a limit_fallback retunes no session and the next lookup uses it", ctx do
    base_dir =
      Path.join(System.tmp_dir!(), "tb-limit-fallback-#{System.unique_integer([:positive])}")

    on_exit(fn -> File.rm_rf!(base_dir) end)
    manifest = Path.join([base_dir, "identity", "archetypes", "coderish.toml"])
    File.mkdir_p!(Path.dirname(manifest))

    preferences = """
    name = "coderish"

    [[model_preferences]]
    model = "gpt-6-luna"
    effort = "max"

    [[model_preferences]]
    model = "claude-opus-5-5"
    effort = "high"
    """

    File.write!(manifest, preferences)
    Archetypes.load!(base_dir)
    session!(ctx.db, "coder-session", %{archetype: "coderish"})
    before = Org.get(ctx.db, "coder-session")
    assert LimitFallback.configured(before) == nil

    File.write!(
      manifest,
      preferences <> "\n[limit_fallback]\nmodel = \"claude-opus-5-5\"\neffort = \"high\"\n"
    )

    Archetypes.load!(base_dir)

    assert Org.get(ctx.db, "coder-session") == before

    assert LimitFallback.configured(before) == %{
             model: Model.new("claude-opus-5-5", effort: "high"),
             harness: nil
           }
  end

  defp session!(db, key, overrides \\ %{}) do
    Org.create(
      db,
      Map.merge(
        %{
          session_key: key,
          display_name: key,
          kind: "custom",
          owner_user_id: "flynn",
          origin: "user:flynn",
          archetype: "default",
          harness: "codex",
          provider: "openai",
          model: Model.new("gpt-6-luna", effort: "max"),
          host: "lab1"
        },
        overrides
      )
    )
  end

  describe "listings (cross-line contract v3.1 R9(ii))" do
    test "every listing surfaces a process attest's byProcess; a session attest is unchanged",
         ctx do
      item =
        Tightbeam.WorkItems.__handle__(ctx.db, "work-item-create", %{
          verb: "work-item-create",
          origin: "user:flynn",
          principal: {:user, "flynn"},
          session_key: nil,
          params: %{title: "R9 listings"}
        })

      assignment = assign!(ctx, item.id)
      assert %{attest: %{id: session_attest}} = session_progress!(ctx, assignment.id, "halfway")

      {:ok, %{id: process_attest}} =
        DB.transaction(ctx.db, fn txn ->
          Assignments.record_model_fallback_attest_in_txn(txn, assignment.id, @note)
        end)

      by_id = fn rows, key -> Map.new(rows, &{Map.fetch!(&1, key), &1}) end

      # REST collections and their wire items.
      {:ok, page} =
        DB.transaction(ctx.db, fn txn ->
          Assignments.list_attests(txn, %{
            assignment_id: assignment.id,
            filters: %{},
            boundary: :earliest,
            limit: 10
          })
        end)

      rows = by_id.(page.rows, :id)
      assert rows[process_attest].by_process == "process:tightbeam"
      refute Map.has_key?(rows[session_attest], :by_process)

      process_item = Tightbeam.StateResources.attest(rows[process_attest])
      session_item = Tightbeam.StateResources.attest(rows[session_attest])
      assert process_item["byProcess"] == "process:tightbeam"
      assert %{"bySession" => nil, "byUser" => nil} = process_item
      refute Map.has_key?(session_item, "byProcess")
      assert session_item["bySession"] == "holder"

      # The single record.
      assert Tightbeam.StateResources.query_attest(ctx.db, process_attest).by_process ==
               "process:tightbeam"

      refute Map.has_key?(
               Tightbeam.StateResources.query_attest(ctx.db, session_attest),
               :by_process
             )

      # The work-state detail (/api/work/:id).
      attests = by_id.(Tightbeam.WorkState.detail(ctx.db, assignment.id).attests, :id)
      assert attests[process_attest].byProcess == "process:tightbeam"
      refute Map.has_key?(attests[session_attest], :byProcess)

      # work-item-trace.
      entries =
        ctx.db
        |> Tightbeam.JobTrace.build(%{
          id: item.id,
          ownerUserId: "flynn",
          state: "open",
          failReason: nil,
          title: "R9 listings"
        })
        |> Map.fetch!(:timeline)
        |> Enum.filter(&(&1.type == "attest"))
        |> by_id.(:id)

      assert entries[process_attest].byProcess == "process:tightbeam"
      refute Map.has_key?(entries[session_attest], :byProcess)
    end
  end

  defp assign!(ctx, work_item_id \\ nil) do
    Assignments.__handle__(ctx.db, "assign", %{
      verb: "assign",
      origin: "user:flynn",
      principal: {:user, "flynn"},
      session_key: "holder",
      target_role: nil,
      role_fallback: false,
      supervision_interval_ms: 1_000,
      params: %{subject: "work", idempotency_key: nil, work_item_id: work_item_id}
    })
  end

  defp session_progress!(ctx, assignment_id, note) do
    Assignments.__handle__(ctx.db, "attest", %{
      verb: "attest",
      origin: "agent:holder",
      principal: {:session, "holder"},
      session_key: nil,
      params: %{assignment_id: assignment_id, kind: "progress", note: note}
    })
  end

  defp enqueue!(db, session_key, prompt) do
    {:appended, message} =
      Projection.append(db, %{session_key: session_key, role: "user", content: prompt})

    {:ok, seq} =
      Ledger.enqueue(db, %{
        session_key: session_key,
        message_id: message.id,
        origin: "user:flynn",
        prompt: prompt
      })

    seq
  end

  # A raw row, naming byProcess only when the case sets it (the predecessor has
  # no such column).
end
