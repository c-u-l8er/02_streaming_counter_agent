# Run with: mix run core_stub.exs

alias StreamingCounterAgent.Protocol

expected_agent_id = "com.example.streaming_counter"
example_dir = Path.expand(__DIR__)

socket_path = "/tmp/opensentience_example_streaming_counter.sock"
File.rm(socket_path)

{:ok, listener} =
  :gen_tcp.listen(0,
    [:binary, packet: 4, active: false, reuseaddr: true, ifaddr: {:local, String.to_charlist(socket_path)}]
  )

token = :crypto.strong_rand_bytes(24) |> Base.url_encode64(padding: false)

IO.puts("\nCore stub listening on #{socket_path}")
IO.puts("Session token (do not log this in real systems): #{token}")
IO.puts("\nIn another terminal, run THIS from the Streaming Counter project folder:\n")
IO.puts("cd #{example_dir}")
IO.puts("OPENSENTIENCE_SOCKET_PATH=#{socket_path} OPENSENTIENCE_SESSION_TOKEN=#{token} mix opensentience.agent")
IO.puts("")
IO.puts("If you run `mix opensentience.agent` from a different folder, you may start a different example agent and tool routing will fail.")
IO.puts("")

{:ok, socket} = :gen_tcp.accept(listener)

hello = Protocol.recv_message!(socket)
IO.puts("\n<- agent says: #{hello["type"]}")
agent_id = get_in(hello, ["payload", "agent_id"]) || "(missing agent_id)"

presented_token = get_in(hello, ["payload", "session_token"])

if presented_token != token do
  IO.puts("\nERROR: agent.hello presented an unexpected session token; refusing connection.")
  IO.puts("Make sure you copied the exact command printed by this stub.")
  :gen_tcp.close(socket)
  :gen_tcp.close(listener)
  System.halt(1)
end

if agent_id != expected_agent_id do
  IO.puts("\nERROR: This stub expects agent_id=#{expected_agent_id} but connected agent_id=#{agent_id}.")
  IO.puts("Make sure you run the agent from: #{example_dir}")
  :gen_tcp.close(socket)
  :gen_tcp.close(listener)
  System.halt(1)
end

Protocol.send_message!(
  socket,
  Protocol.reply_envelope(hello, "core.welcome", %{
    "accepted_version" => 1,
    "session_id" => "stub_session:" <> StreamingCounterAgent.UUID.v4(),
    "heartbeat_interval_ms" => 5_000,
    "max_frame_bytes" => 4_194_304,
    "server" => %{"core_version" => "stub", "instance_id" => "stub"}
  })
)

register = Protocol.recv_message!(socket)
IO.puts("<- agent says: #{register["type"]}")

tools = get_in(register, ["payload", "tools"]) || []
registered_tool_ids = Enum.map(tools, & &1["tool_id"]) |> Enum.reject(&is_nil/1)

Protocol.send_message!(
  socket,
  Protocol.reply_envelope(register, "core.tools.registered", %{
    "registered" => registered_tool_ids,
    "rejected" => []
  })
)

call_id = StreamingCounterAgent.UUID.v4()
request_id = "stub_request:" <> StreamingCounterAgent.UUID.v4()

Protocol.send_message!(
  socket,
  Protocol.envelope(
    "core.tool.call",
    %{
      "call_id" => call_id,
      "tool_id" => "#{agent_id}/count_to",
      "input" => %{"n" => 50, "delay_ms" => 150},
      "timeout_ms" => 30_000
    },
    %{
      "request_id" => request_id,
      "correlation_id" => "stub_chat_session:streaming"
    }
  )
)

# Cancel after ~1s
spawn(fn ->
  Process.sleep(1_000)

  Protocol.send_message!(
    socket,
    Protocol.envelope(
      "core.tool.cancel",
      %{"call_id" => call_id, "reason" => "stub requested cancel"},
      %{
        "request_id" => request_id,
        "correlation_id" => "stub_chat_session:streaming"
      }
    )
  )
end)

# Read until tool.result for this call_id
await_result = fn await_result ->
  case Protocol.recv_message(socket) do
    {:ok, msg} ->
      case msg["type"] do
        "agent.tool.stream" ->
          text = get_in(msg, ["payload", "data", "text"])
          IO.puts("stream: #{text}")
          await_result.(await_result)

        "agent.tool.cancel_ack" ->
          IO.inspect(msg, label: "cancel_ack")
          await_result.(await_result)

        "agent.tool.result" ->
          IO.inspect(msg, label: "result")

        other ->
          IO.puts("ignoring message type: #{other}")
          await_result.(await_result)
      end

    :closed ->
      IO.puts("\nCore stub: socket closed before receiving agent.tool.result.")
      IO.puts("Hint: the agent process may have crashed or exited early. Check the agent terminal output.")
      IO.puts("If you just changed agent code, re-run both terminals (restart this stub and the agent) to get a fresh socket + token.")
      :closed

    {:error, reason} ->
      IO.puts("\nCore stub: recv failed: #{inspect(reason)}")
      IO.puts("Hint: check the agent terminal output, then restart stub + agent.")
      {:error, reason}
  end
end

await_result.(await_result)

:gen_tcp.close(socket)
:gen_tcp.close(listener)
