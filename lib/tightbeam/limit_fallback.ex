defmodule Tightbeam.LimitFallback do
  @moduledoc """
  Durable state for the per-archetype limit-fallback switch (contract c v1.4,
  phase c1). This module owns the records; the evaluation and the switch
  itself run elsewhere and call in here inside their own transactions.

  - The configured fallback is the archetype's `[limit_fallback]`, read from
    the archetype as currently loaded (`Tightbeam.Archetypes.limit_fallback/1`).
    Nothing here retunes a session when a manifest is published.
  - A session may carry a fallback-off marker (R10): who set it, when, and an
    optional reason. A marked session is `restricted?/1`.
  - A switched session carries fallback-active state (R8a): since when, the
    tuple it was switched from, and the trigger. Any later tune of the session
    clears it; the switch sets it after its own swap, in the same transaction.
  - One evaluation row per session and trigger (a failed turn for T1, an
    incident for T2) holds the T1 claim hold and its single outcome. A row
    with no outcome is a standing hold: the session's lane claims nothing
    while it stands, and the outcome's commit releases it.
  - Withheld T1 outcomes are announced once per limit episode (R11, v1.4).
    The one withheld evaluation that filed an episode's notice and fact
    carries `withheldEpisode`, the seq of the episode's first failed turn;
    `UNIQUE (sessionKey, withheldEpisode)` lets no second one carry it.
  """

  alias Tightbeam.{Archetypes, DB, EventLog, Model, Org}
  alias Tightbeam.DB.Txn

  @process "process:tightbeam"
  @attest_note_prefix "model-fallback applied "

  ## Configuration (R1, R2)

  @doc """
  The configured fallback of the session's archetype as currently loaded, or
  nil when it declares none (R3: behaviour is then exactly as without this).
  """
  @spec configured(Org.session() | String.t()) :: Archetypes.limit_fallback() | nil
  def configured(%{archetype: archetype}), do: configured(archetype)
  def configured(archetype) when is_binary(archetype), do: Archetypes.limit_fallback(archetype)

  ## Restriction marker (R10)

  @doc "Whether the session carries the fallback-off marker."
  @spec restricted?(Org.session()) :: boolean()
  def restricted?(%{limit_fallback_off: marker}), do: not is_nil(marker)

  @doc """
  Set (`:off`) or clear (`:on`) the fallback-off marker. `actor` is the
  principal of the tune or spawn that sets it. Records one lifecycle event.
  Returns the updated session.
  """
  @spec set_restriction_in_txn(Txn.t(), String.t(), :off | :on, String.t(), String.t() | nil) ::
          Org.session()
  def set_restriction_in_txn(%Txn{} = txn, session_key, :off, actor, reason)
      when is_binary(actor) and actor != "" and (is_nil(reason) or is_binary(reason)) do
    marker = restriction_marker(actor, reason)
    session = Org.set_limit_fallback_off_in_txn(txn, session_key, marker)

    EventLog.lifecycle_in_txn(
      txn,
      "limit-fallback-off",
      session_key,
      JSON.encode!(%{"by" => actor, "reason" => marker.reason})
    )

    session
  end

  def set_restriction_in_txn(%Txn{} = txn, session_key, :on, actor, _reason)
      when is_binary(actor) and actor != "" do
    session = Org.set_limit_fallback_off_in_txn(txn, session_key, nil)

    EventLog.lifecycle_in_txn(
      txn,
      "limit-fallback-on",
      session_key,
      JSON.encode!(%{"by" => actor})
    )

    session
  end

  @doc """
  Record the lifecycle event of a marker a spawn stored with its new row
  (`spawn --limit-fallback off`). Nothing for an unrestricted spawn.
  """
  @spec record_spawn_restriction_in_txn(Txn.t(), Org.session()) :: :ok
  def record_spawn_restriction_in_txn(%Txn{}, %{limit_fallback_off: nil}), do: :ok

  def record_spawn_restriction_in_txn(%Txn{} = txn, %{
        session_key: session_key,
        limit_fallback_off: %{by: by, reason: reason}
      }) do
    EventLog.lifecycle_in_txn(
      txn,
      "limit-fallback-off",
      session_key,
      JSON.encode!(%{"by" => by, "reason" => reason})
    )
  end

  @doc false
  # The marker a spawn stores with the new row (Org.create_in_txn/2).
  @spec restriction_marker(String.t(), String.t() | nil) :: map()
  def restriction_marker(actor, reason) do
    reason =
      case reason do
        value when is_binary(value) -> if String.trim(value) == "", do: nil, else: value
        nil -> nil
      end

    %{by: actor, at: System.system_time(:millisecond), reason: reason}
  end

  ## Fallback-active (R8a)

  @doc "Whether the session is on its configured fallback after an applied switch."
  @spec fallback_active?(Org.session()) :: boolean()
  def fallback_active?(%{fallback_active: state}), do: not is_nil(state)

  @doc """
  Mark the session fallback-active. Phase 2's switch calls this inside the
  swap transaction (its `on_swap_interlock`), after the swap, so the tune
  path's own clear does not undo it. `from` is the pre-switch tuple; `trigger`
  is `{:turn, seq}` or `{:incident, id}`. Returns the updated session.
  """
  @spec set_fallback_active_in_txn(Txn.t(), String.t(), %{
          since: non_neg_integer(),
          from: %{harness: String.t(), model: Model.t()},
          trigger: {:turn, pos_integer()} | {:incident, String.t()}
        }) :: Org.session()
  def set_fallback_active_in_txn(%Txn{} = txn, session_key, %{
        since: since,
        from: %{harness: harness, model: %Model{} = model},
        trigger: trigger
      })
      when is_integer(since) and since >= 0 and is_binary(harness) do
    Org.set_fallback_active_in_txn(txn, session_key, %{
      since: since,
      from: %{harness: harness, model: model},
      trigger: trigger_ref(trigger)
    })
  end

  @doc """
  Clear fallback-active. Every tune that changes the session's selection calls
  this in its own commit, before any swap interlock runs.
  """
  @spec clear_fallback_active_in_txn(Txn.t(), String.t()) :: Org.session()
  def clear_fallback_active_in_txn(%Txn{} = txn, session_key),
    do: Org.set_fallback_active_in_txn(txn, session_key, nil)

  @doc "The stored text of a trigger: `turn:<seq>` or `incident:<id>`."
  @spec trigger_ref({:turn, pos_integer()} | {:incident, String.t()}) :: String.t()
  def trigger_ref({:turn, seq}) when is_integer(seq) and seq > 0, do: "turn:#{seq}"
  def trigger_ref({:incident, id}) when is_binary(id) and id != "", do: "incident:" <> id

  ## Claim hold and outcomes (R5, R11)

  @type trigger :: {:turn, pos_integer()} | {:incident, String.t()}
  @type evaluation :: %{
          id: pos_integer(),
          session_key: String.t(),
          trigger: trigger(),
          held_at: non_neg_integer() | nil,
          outcome: String.t() | nil,
          reason: String.t() | nil,
          withheld_episode: pos_integer() | nil,
          created_at: non_neg_integer(),
          decided_at: non_neg_integer() | nil
        }

  @doc """
  Set the T1 claim hold for a failed turn, inside that turn's terminal
  transaction. A trigger already evaluated or already held is not held again:
  the result says which, so a re-entered evaluation yields no second outcome.
  """
  @spec hold_in_txn(Txn.t(), String.t(), pos_integer()) ::
          {:held, evaluation()} | {:already_held, evaluation()} | {:decided, evaluation()}
  def hold_in_txn(%Txn{} = txn, session_key, turn_seq)
      when is_binary(session_key) and is_integer(turn_seq) and turn_seq > 0 do
    now = System.system_time(:millisecond)

    Txn.q(
      txn,
      """
      INSERT INTO limit_fallback_evaluations (sessionKey, turnSeq, heldAt, createdAt)
      VALUES (?1, ?2, ?3, ?3)
      ON CONFLICT (sessionKey, turnSeq) DO NOTHING
      """,
      [session_key, turn_seq, now]
    )

    inserted? = Txn.changes(txn) == 1
    evaluation = evaluation_in_txn(txn, session_key, {:turn, turn_seq})

    cond do
      inserted? -> {:held, evaluation}
      is_nil(evaluation.outcome) -> {:already_held, evaluation}
      true -> {:decided, evaluation}
    end
  end

  @doc "Whether the session has a standing claim hold (an evaluation with no outcome)."
  @spec held?(DB.server(), String.t()) :: boolean()
  def held?(db \\ DB, session_key) do
    {:ok, rows} =
      DB.query(
        db,
        "SELECT 1 FROM limit_fallback_evaluations WHERE sessionKey=?1 AND outcome IS NULL LIMIT 1",
        [session_key]
      )

    rows != []
  end

  @doc """
  Commit the one outcome of an evaluation, releasing its hold if it had one.
  `{:recorded, evaluation}` the first time; `{:duplicate, evaluation}` when the
  trigger already has an outcome, in which case nothing is written and the
  caller emits nothing (R5 exactly once; R14 one lifecycle event per trigger). Call it in the
  transaction that writes the outcome's other records: the swap transaction
  for `:applied`, the withhold transaction for `{:withheld, reason}`.
  """
  @spec record_outcome_in_txn(Txn.t(), String.t(), trigger(), :applied | {:withheld, String.t()}) ::
          {:recorded, evaluation()} | {:duplicate, evaluation()}
  def record_outcome_in_txn(%Txn{} = txn, session_key, trigger, outcome) do
    {value, reason} =
      case outcome do
        :applied -> {"applied", nil}
        {:withheld, reason} when is_binary(reason) and reason != "" -> {"withheld", reason}
      end

    now = System.system_time(:millisecond)
    {column, ref} = trigger_column(trigger)

    case evaluation_in_txn(txn, session_key, trigger) do
      nil ->
        Txn.q(
          txn,
          """
          INSERT INTO limit_fallback_evaluations
            (sessionKey, #{column}, outcome, reason, createdAt, decidedAt)
          VALUES (?1, ?2, ?3, ?4, ?5, ?5)
          """,
          [session_key, ref, value, reason, now]
        )

        {:recorded, evaluation_in_txn(txn, session_key, trigger)}

      %{outcome: nil, id: id} ->
        Txn.q(
          txn,
          """
          UPDATE limit_fallback_evaluations SET outcome=?2, reason=?3, decidedAt=?4
          WHERE id=?1 AND outcome IS NULL
          """,
          [id, value, reason, now]
        )

        if Txn.changes(txn) != 1, do: raise("limit fallback outcome race on evaluation #{id}")
        {:recorded, evaluation_in_txn(txn, session_key, trigger)}

      decided ->
        {:duplicate, decided}
    end
  end

  @doc "The evaluation of one trigger, or nil."
  @spec evaluation_in_txn(Txn.t(), String.t(), trigger()) :: evaluation() | nil
  def evaluation_in_txn(%Txn{} = txn, session_key, trigger) do
    {column, ref} = trigger_column(trigger)

    case Txn.q(
           txn,
           "SELECT #{evaluation_columns()} FROM limit_fallback_evaluations WHERE sessionKey=?1 AND #{column}=?2",
           [session_key, ref]
         ) do
      [row] -> to_evaluation(row)
      [] -> nil
    end
  end

  @doc """
  Claim the announcement of a limit episode for one withheld T1 evaluation,
  in the transaction that commits that outcome (R11, v1.4). `episode` is the
  seq of the episode's first failed turn
  (`Tightbeam.HarnessHealth.limit_episode_first_seq_in_txn/3`). `true` when
  no evaluation of the session has announced that episode yet: this one now
  carries it and its outcome files the episode's notice and fact. `false`
  otherwise; the caller then records the outcome and its lifecycle event
  only. The claim is a stored column, so it holds across restarts, and it
  reads nothing of the owner-alert setting.
  """
  @spec claim_withheld_episode_in_txn(Txn.t(), evaluation(), pos_integer()) :: boolean()
  def claim_withheld_episode_in_txn(
        %Txn{} = txn,
        %{id: id, session_key: session_key, outcome: "withheld", trigger: {:turn, _seq}},
        episode
      )
      when is_integer(episode) and episode > 0 do
    Txn.q(
      txn,
      """
      UPDATE limit_fallback_evaluations SET withheldEpisode=?2
      WHERE id=?1 AND withheldEpisode IS NULL
        AND NOT EXISTS (
          SELECT 1 FROM limit_fallback_evaluations
          WHERE sessionKey=?3 AND withheldEpisode=?2
        )
      """,
      [id, episode, session_key]
    )

    Txn.changes(txn) == 1
  end

  @doc """
  Every standing hold. At gateway start, before any lane claims, phase 2
  releases each with a withheld `switch-failed:interrupted` outcome.
  """
  @spec outstanding_holds_in_txn(Txn.t()) :: [evaluation()]
  def outstanding_holds_in_txn(%Txn{} = txn) do
    txn
    |> Txn.q(
      "SELECT #{evaluation_columns()} FROM limit_fallback_evaluations WHERE outcome IS NULL ORDER BY id"
    )
    |> Enum.map(&to_evaluation/1)
  end

  defp trigger_column({:turn, seq}) when is_integer(seq) and seq > 0, do: {"turnSeq", seq}

  defp trigger_column({:incident, id}) when is_binary(id) and id != "",
    do: {"incidentId", id}

  defp evaluation_columns,
    do:
      "id, sessionKey, turnSeq, incidentId, heldAt, outcome, reason, withheldEpisode, " <>
        "createdAt, decidedAt"

  defp to_evaluation([
         id,
         session_key,
         turn_seq,
         incident_id,
         held_at,
         outcome,
         reason,
         withheld_episode,
         created_at,
         decided_at
       ]) do
    %{
      id: id,
      session_key: session_key,
      trigger: if(turn_seq, do: {:turn, turn_seq}, else: {:incident, incident_id}),
      held_at: held_at,
      outcome: outcome,
      reason: reason,
      withheld_episode: withheld_episode,
      created_at: created_at,
      decided_at: decided_at
    }
  end

  ## Progress record (R12)

  @doc "The note prefix the attests CHECK admits for the process progress attest."
  @spec attest_note_prefix() :: String.t()
  def attest_note_prefix, do: @attest_note_prefix

  @doc "The only principal that may author the process progress attest."
  @spec process_principal() :: String.t()
  def process_principal, do: @process
end
