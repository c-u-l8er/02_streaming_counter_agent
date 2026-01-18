defmodule StreamingCounterAgent.Agent do
  @moduledoc false

  alias StreamingCounterAgent.{Manifest, Protocol, Tools}

  def run(opts) when is_list(opts) do
    socket_path = Keyword.fetch!(opts, :socket_path)
    session_token = Keyword.fetch!(opts, :session_token)

    manifest = Manifest.load!()
    agent_id = Manifest.agent_id!(manifest)
    agent_version = Manifest.agent_version!(manifest)
    capabilities = Manifest.capabilities(manifest)

    socket = Protocol.connect_uds!(socket_path)

    Protocol.send_message!(
      socket,
      Protocol.envelope("agent.hello", %{
        "session_token" => session_token,
        "agent_id" => agent_id,
        "agent_version" => agent_version,
        "protocol" => %{
          "supported_versions" => [1],
          "capabilities" => capabilities
        },
        "sdk" => %{"name" => "example_inline", "version" => "0.1.0"}
      })
    )

    welcome = Protocol.recv_message!(socket, 30_000)

    if Map.get(welcome, "type") != "core.welcome" do
      raise "expected core.welcome, got: #{inspect(welcome)}"
    end

    if Map.has_key?(welcome, "error") do
      raise "core rejected handshake: #{inspect(welcome["error"])}"
    end

    Protocol.send_message!(
      socket,
      Protocol.envelope("agent.tools.register", %{
        "tools" => Tools.tool_defs(agent_id),
        "replace" => true
      })
    )

    registered = Protocol.recv_message!(socket, 30_000)

    if Map.get(registered, "type") != "core.tools.registered" do
      raise "expected core.tools.registered, got: #{inspect(registered)}"
    end

    loop(socket, %{agent_id: agent_id, pending: []})
  end

  defp loop(socket, state) do
    case next_message(socket, state) do
      {:ok, msg, state} ->
        case Map.get(msg, "type") do
          "core.tool.call" ->
            state = handle_tool_call(socket, msg, state)
            loop(socket, state)

          "core.tool.cancel" ->
            # Cancel received when no tool is running; ack but do nothing.
            handle_cancel(socket, msg, accepted: false, note: "no in-flight call")
            loop(socket, state)

          _other ->
            loop(socket, state)
        end

      :closed ->
        :ok

      {:error, reason} ->
        raise "recv failed: #{inspect(reason)}"
    end
  end

  defp next_message(_socket, %{pending: [msg | rest]} = state) do
    {:ok, msg, %{state | pending: rest}}
  end

  defp next_message(socket, state) do
    case Protocol.recv_message(socket, :infinity) do
      {:ok, msg} -> {:ok, msg, state}
      :closed -> :closed
      {:error, reason} -> {:error, reason}
    end
  end

  defp stash(state, msg), do: %{state | pending: state.pending ++ [msg]}

  defp handle_tool_call(socket, msg, state) do
    agent_id = state.agent_id

    payload = Map.fetch!(msg, "payload")
    call_id = Map.fetch!(payload, "call_id")
    tool_id = Map.fetch!(payload, "tool_id")
    input = Map.get(payload, "input", %{})

    started_at = Protocol.now_rfc3339()

    case tool_id do
      tool when tool == agent_id <> "/count_to" ->
        do_count_to(socket, msg, call_id, input, state)

      _ ->
        err = %{
          "code" => "tool.not_found",
          "message" => "Unknown tool_id: #{tool_id}",
          "retryable" => false,
          "where" => "agent.router"
        }

        Protocol.send_message!(
          socket,
          Protocol.reply_envelope(
            msg,
            "agent.tool.result",
            %{
              "call_id" => call_id,
              "status" => "failed",
              "started_at" => started_at,
              "finished_at" => Protocol.now_rfc3339(),
              "error" => err
            }
          )
        )

        state
    end
  end

  defp do_count_to(socket, call_msg, call_id, input, state) do
    started_at = Protocol.now_rfc3339()

    with {:ok, %{n: n, delay_ms: delay_ms}} <- Tools.count_to_args(input) do
      Enum.reduce_while(1..n, {0, state}, fn i, {_count, st} ->
        case poll_cancel(socket, call_id, st) do
          {:continue, st} ->
            Protocol.send_message!(
              socket,
              Protocol.reply_envelope(
                call_msg,
                "agent.tool.stream",
                %{
                  "call_id" => call_id,
                  "seq" => i,
                  "channel" => "status",
                  "data" => %{"text" => "count #{i}/#{n}"}
                }
              )
            )

            if delay_ms > 0, do: Process.sleep(delay_ms)
            {:cont, {i, st}}

          {:canceled, reason, st} ->
            Protocol.send_message!(
              socket,
              Protocol.reply_envelope(
                call_msg,
                "agent.tool.stream",
                %{
                  "call_id" => call_id,
                  "seq" => i,
                  "channel" => "status",
                  "data" => %{"text" => "canceled: #{reason}"},
                  "done" => true
                }
              )
            )

            {:halt, {:canceled, i - 1, reason, st}}

          :closed ->
            {:halt, {:closed, st}}

          {:error, reason, st} ->
            {:halt, {:error, reason, st}}
        end
      end)
      |> case do
        {counted, st} when is_integer(counted) ->
          Protocol.send_message!(
            socket,
            Protocol.reply_envelope(
              call_msg,
              "agent.tool.result",
              %{
                "call_id" => call_id,
                "status" => "succeeded",
                "output" => %{"counted" => counted, "canceled" => false},
                "started_at" => started_at,
                "finished_at" => Protocol.now_rfc3339()
              }
            )
          )

          st

        {:canceled, counted, _reason, st} ->
          Protocol.send_message!(
            socket,
            Protocol.reply_envelope(
              call_msg,
              "agent.tool.result",
              %{
                "call_id" => call_id,
                "status" => "canceled",
                "output" => %{"counted" => counted, "canceled" => true},
                "error" => %{
                  "code" => "tool.canceled",
                  "message" => "Canceled by core request",
                  "retryable" => true,
                  "where" => "agent.tools"
                },
                "started_at" => started_at,
                "finished_at" => Protocol.now_rfc3339()
              }
            )
          )

          st

        {:closed, st} ->
          st

        {:error, reason, st} ->
          Protocol.send_message!(
            socket,
            Protocol.reply_envelope(
              call_msg,
              "agent.tool.result",
              %{
                "call_id" => call_id,
                "status" => "failed",
                "started_at" => started_at,
                "finished_at" => Protocol.now_rfc3339(),
                "error" => %{
                  "code" => "tool.internal_error",
                  "message" => "internal error while running tool",
                  "details" => %{"reason" => inspect(reason)},
                  "retryable" => false,
                  "where" => "agent.tools"
                }
              }
            )
          )

          st
      end
    else
      {:error, reason} ->
        Protocol.send_message!(
          socket,
          Protocol.reply_envelope(
            call_msg,
            "agent.tool.result",
            %{
              "call_id" => call_id,
              "status" => "failed",
              "started_at" => started_at,
              "finished_at" => Protocol.now_rfc3339(),
              "error" => %{
                "code" => "tool.invalid_input",
                "message" => reason,
                "retryable" => false,
                "where" => "agent.tools"
              }
            }
          )
        )

        state
    end
  end

  # Poll socket for cancel messages without blocking.
  # Returns one of:
  # - {:continue, state}
  # - {:canceled, reason, state}
  # - :closed
  # - {:error, reason, state}
  defp poll_cancel(socket, call_id, state) do
    case Protocol.recv_message(socket, 0) do
      {:ok, %{"type" => "core.tool.cancel"} = cancel_msg} ->
        payload = Map.get(cancel_msg, "payload", %{})

        if Map.get(payload, "call_id") == call_id do
          reason = Map.get(payload, "reason", "(no reason)")
          handle_cancel(socket, cancel_msg, accepted: true, note: "canceling", call_id: call_id)
          {:canceled, reason, state}
        else
          {:continue, stash(state, cancel_msg)}
        end

      {:ok, other_msg} ->
        {:continue, stash(state, other_msg)}

      {:error, :timeout} ->
        {:continue, state}

      :closed ->
        :closed

      {:error, reason} ->
        {:error, reason, state}
    end
  end

  defp handle_cancel(socket, cancel_msg, opts) do
    call_id = Keyword.get(opts, :call_id, get_in(cancel_msg, ["payload", "call_id"]))
    accepted = Keyword.fetch!(opts, :accepted)
    note = Keyword.get(opts, :note)

    Protocol.send_message!(
      socket,
      Protocol.reply_envelope(
        cancel_msg,
        "agent.tool.cancel_ack",
        %{
          "call_id" => call_id,
          "accepted" => accepted
        }
        |> maybe_put("note", note)
      )
    )
  end

  defp maybe_put(map, _k, nil), do: map
  defp maybe_put(map, k, v), do: Map.put(map, k, v)
end
