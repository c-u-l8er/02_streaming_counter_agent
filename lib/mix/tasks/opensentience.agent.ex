defmodule Mix.Tasks.Opensentience.Agent do
  use Mix.Task

  @shortdoc "Run the StreamingCounterAgent as an OpenSentience Agent"

  @impl true
  def run(_args) do
    Mix.Task.run("app.start")

    socket_path = System.fetch_env!("OPENSENTIENCE_SOCKET_PATH")
    session_token = System.fetch_env!("OPENSENTIENCE_SESSION_TOKEN")

    StreamingCounterAgent.Agent.run(socket_path: socket_path, session_token: session_token)
  end
end
