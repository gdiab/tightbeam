defmodule Tightbeam.OperationalEvidence do
  @moduledoc false

  alias Tightbeam.{ArtifactEvidence, Artifacts, Mementos}
  alias Tightbeam.DB.Txn

  # Eligibility and the applicable evidence route belong to the loaded policy.
  # This checks only the submitted artifact and its original producer. A
  # retained artifact route is evidence only when its captured bytes, cited
  # digest, recorded digest, and assignment attribution all agree.
  def validate!(%Txn{} = txn, call) do
    assignment_id = call.params[:assignment_id]
    artifact_id = call.params[:artifact_id]
    digest = call.params[:content_sha256]

    {holder, work_item_id} =
      case Txn.q(
             txn,
             """
             SELECT a.holderKey,a.workItemId
             FROM assignments a
             JOIN sessions s ON s.sessionKey=a.holderKey
             JOIN work_items w ON w.id=a.workItemId
             WHERE a.id=?1 AND a.state='open' AND a.reviewsAssignmentId IS NULL
               AND s.state='active' AND s.ownerUserId=w.ownerUserId
             """,
             [assignment_id]
           ) do
        [[holder, item]] when call.principal == {:session, holder} ->
          {holder, item}

        _ ->
          invalid!(
            "assignment",
            "requires the active original holder of an open producing assignment"
          )
      end

    artifact = Artifacts.get_in_txn(txn, artifact_id)
    unless artifact, do: unavailable!(artifact_id)

    unless same_owner?(txn, artifact, work_item_id),
      do: invalid!("artifact attribution", "must belong to the same owner user")

    unless is_binary(digest) and Regex.match?(~r/\A[0-9a-f]{64}\z/, digest),
      do: invalid!("contentSha256", "does not match the captured artifact bytes")

    attribution =
      [
        artifact.produced_by_assignment_id != assignment_id &&
          "producing assignment is #{artifact.produced_by_assignment_id || "none"}, " <>
            "expected #{assignment_id}",
        artifact.work_item_id != work_item_id &&
          "work item is #{artifact.work_item_id || "none"}, expected #{work_item_id}",
        artifact.created_by_session != holder &&
          "creating session is #{artifact.created_by_session || "none"}, expected #{holder}"
      ]
      |> Enum.filter(& &1)

    content = ArtifactEvidence.get(call, artifact)
    actual = content && content.actual
    recorded = artifact.content_sha256

    mismatch? = digest != recorded or (not is_nil(content) and digest != actual)

    failures =
      []
      |> maybe_add_failure(
        attribution != [],
        "artifact #{artifact_id} is not self-attributed: #{Enum.join(attribution, "; ")}; " <>
          "record the artifact from the holder session with --work-item #{work_item_id} " <>
          "--produced-by-assignment #{assignment_id}"
      )
      |> maybe_add_failure(
        is_nil(content),
        "artifact #{artifact_id} has no captured content; record it again with " <>
          "artifact-record --content-base64 <bytes> (or the carried --capture route), " <>
          "then cite the new artifact id and hash"
      )
      |> maybe_add_failure(
        mismatch?,
        mismatch_message(artifact_id, digest, actual, recorded)
      )

    case failures do
      [] ->
        :ok

      failures ->
        code =
          cond do
            attribution != [] -> "operational_evidence_unattributed"
            is_nil(content) -> "content_not_captured"
            true -> "operational_evidence_hash_mismatch"
          end

        raise(Mementos.Refusal, code: code, message: Enum.join(failures, "; "))
    end

    {%{assignment_id: assignment_id, artifact_id: artifact_id, sha256: digest}, []}
  end

  # The artifact belongs to the owner user of its work item, or of the session
  # that recorded it when it names no work item.
  defp same_owner?(txn, artifact, work_item_id) do
    case Txn.q(
           txn,
           """
           SELECT COALESCE(aw.ownerUserId, creator.ownerUserId), w.ownerUserId
           FROM work_items w
           LEFT JOIN work_items aw ON aw.id=?2
           LEFT JOIN sessions creator ON creator.sessionKey=?3
           WHERE w.id=?1
           """,
           [work_item_id, artifact.work_item_id, artifact.created_by_session]
         ) do
      [[owner, owner]] when is_binary(owner) -> true
      _ -> false
    end
  end

  defp mismatch_message(artifact_id, digest, actual, recorded) do
    remedy =
      if not is_nil(actual) and actual == recorded do
        "cite the captured artifact as --artifact #{artifact_id} --sha256 #{recorded}; " <>
          "on an operational card, --receipt #{artifact_id}:#{recorded} is also valid"
      else
        "record a corrected immutable artifact with captured bytes using " <>
          "artifact-record --content-base64 <bytes> or the carried --capture route"
      end

    "artifact #{artifact_id} evidence does not match: cited #{artifact_id}:#{digest}; " <>
      "captured bytes sha256 #{actual || "unavailable"}; recorded hash #{recorded || "none"}; " <>
      remedy
  end

  defp maybe_add_failure(failures, true, message), do: failures ++ [message]
  defp maybe_add_failure(failures, false, _message), do: failures

  defp unavailable!(id),
    do:
      raise(Mementos.Refusal,
        code: "content_not_captured",
        message:
          "captured content unavailable for #{id}; record the artifact again with " <>
            "artifact-record --content-base64 <bytes> (or the carried --capture route), " <>
            "then cite the new artifact id and hash"
      )

  defp invalid!(field, reason),
    do:
      raise(Mementos.Refusal,
        code: "operational_evidence_invalid",
        message: "#{field}: #{reason}; record a corrected immutable artifact"
      )
end
