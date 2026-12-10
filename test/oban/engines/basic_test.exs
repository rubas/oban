defmodule Oban.Engines.BasicTest do
  use Oban.Case, async: true

  import Ecto.Query

  alias Oban.Engines.Basic

  test "inserting jobs with a custom prefix" do
    name = start_supervised_oban!(prefix: "private")

    Oban.insert!(name, Worker.new(%{ref: 1, action: "OK"}))

    assert [%Job{}] = Repo.all(Job, prefix: "private")
  end

  test "inserting unique jobs with a custom prefix" do
    name = start_supervised_oban!(prefix: "private")
    opts = [unique: [period: 60, fields: [:worker]]]

    Oban.insert!(name, Worker.new(%{ref: 1, action: "OK"}, opts))
    Oban.insert!(name, Worker.new(%{ref: 2, action: "OK"}, opts))

    assert [%Job{args: %{"ref" => 1}}] = Repo.all(Job, prefix: "private")
  end

  test "staging jobs transitions eligible jobs to available" do
    conf = Config.new(repo: Repo)
    job = insert!(%{ref: 1}, state: "scheduled", scheduled_at: seconds_ago(10))
    future = insert!(%{ref: 2}, state: "scheduled", scheduled_at: seconds_from_now(60))

    assert {:ok, [%{id: staged_id, state: "scheduled"}]} = Basic.stage_jobs(conf, Job, limit: 10)
    assert staged_id == job.id
    assert %{state: "available"} = Repo.reload(job)
    assert %{state: "scheduled"} = Repo.reload(future)
  end
end

defmodule Oban.Engines.BasicConcurrentTest do
  use Oban.Case, async: false

  import Ecto.Query

  alias Oban.Engines.Basic

  @tag :unboxed
  test "staging jobs skips rows locked by concurrent cancellation" do
    conf = Config.new(repo: UnboxedRepo)

    locked_job =
      %{ref: 1, action: "OK"}
      |> Worker.new(state: "scheduled", scheduled_at: seconds_ago(5))
      |> UnboxedRepo.insert!()

    due_job =
      %{ref: 2, action: "OK"}
      |> Worker.new(state: "scheduled", scheduled_at: seconds_ago(10))
      |> UnboxedRepo.insert!()

    parent = self()

    canceller =
      Task.async(fn ->
        UnboxedRepo.transaction(fn ->
          :ok = Basic.cancel_job(conf, locked_job)

          send(parent, :locked)

          receive do
            :commit -> :ok
          end
        end)
      end)

    assert_receive :locked

    # With FOR UPDATE SKIP LOCKED the stager skips the locked row, stages the unlocked
    # due job immediately, and never overwrites the concurrent cancellation once committed.
    due_id = due_job.id
    assert {:ok, [%{id: ^due_id, state: "scheduled"}]} = Basic.stage_jobs(conf, Job, limit: 1)

    send(canceller.pid, :commit)
    assert {:ok, :ok} = Task.await(canceller)

    assert {:ok, []} = Basic.stage_jobs(conf, Job, limit: 10)
    assert %{state: "cancelled"} = UnboxedRepo.get!(Job, locked_job.id)
    assert %{state: "available"} = UnboxedRepo.get!(Job, due_job.id)
  end

  @tag :unboxed
  test "staging jobs with a joined queryable skips locked rows and respects limit" do
    conf = Config.new(repo: UnboxedRepo)

    locked_job =
      %{ref: 1, action: "OK"}
      |> Worker.new(state: "scheduled", scheduled_at: seconds_ago(5))
      |> UnboxedRepo.insert!()

    due_job =
      %{ref: 2, action: "OK"}
      |> Worker.new(state: "scheduled", scheduled_at: seconds_ago(10))
      |> UnboxedRepo.insert!()

    joined_query =
      from(j in Job,
        join: s in Job,
        on: j.id == s.id,
        where: s.priority == 0
      )

    parent = self()

    canceller =
      Task.async(fn ->
        UnboxedRepo.transaction(fn ->
          :ok = Basic.cancel_job(conf, locked_job)
          send(parent, :locked)

          receive do
            :commit -> :ok
          end
        end)
      end)

    assert_receive :locked

    due_id = due_job.id

    assert {:ok, [%{id: ^due_id, state: "scheduled"}]} =
             Basic.stage_jobs(conf, joined_query, limit: 1)

    send(canceller.pid, :commit)
    assert {:ok, :ok} = Task.await(canceller)
    assert %{state: "cancelled"} = UnboxedRepo.get!(Job, locked_job.id)
  end
end
