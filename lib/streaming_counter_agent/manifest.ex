defmodule StreamingCounterAgent.Manifest do
  @moduledoc false

  def load!(path \\ "opensentience.agent.json") do
    path
    |> File.read!()
    |> Jason.decode!()
  end

  def agent_id!(manifest), do: Map.fetch!(manifest, "id")
  def agent_version!(manifest), do: Map.fetch!(manifest, "version")
  def capabilities(manifest), do: Map.get(manifest, "capabilities", [])
end
