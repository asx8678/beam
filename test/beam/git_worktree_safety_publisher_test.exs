defmodule Beam.GitWorktreeSafetyPublisherTest do
  use ExUnit.Case, async: true

  import Bitwise

  alias Beam.Git.{CLI, FakeProvider, Mirror, Publisher, Safety, Worktree}
  alias Beam.Git.Publisher.PRIdentity
  alias Beam.Git.Safety.Decision
  alias Beam.Redactor
  alias Beam.TestSupport.GitFixture

  defp unique_tmp(prefix) do
    dir =
      Path.join(
        System.tmp_dir!(),
        "beam_#{prefix}_#{System.unique_integer([:positive, :monotonic])}"
      )

    File.mkdir_p!(dir)
    dir
  end

  # ---------------------------------------------------------------------------
  # 1. Mirror SHA Pinning, Read-Only Snapshot & PR Resolution
  # ---------------------------------------------------------------------------

  describe "Beam.Git.Mirror" do
    test "syncs bare mirror, pins immutable commit SHA, exports read-only snapshot, and enforces read-only review" do
      fixture = GitFixture.create_repo()
      tmp = unique_tmp("mirror")
      mirror_path = Path.join(tmp, "proj_1.git")
      snap_dir = Path.join(tmp, "snapshot")

      try do
        assert {:ok, ^mirror_path} = Mirror.ensure_mirror(fixture.bare_path, mirror_path)
        assert {:ok, pinned_sha} = Mirror.pin_commit(mirror_path, fixture.default_branch)
        assert pinned_sha == fixture.base_sha
        assert CLI.valid_commit_sha?(pinned_sha)

        # Read-only review refuses init_run_branch
        assert {:error, :read_only_review_run} =
                 Mirror.init_run_branch(mirror_path, "run_ro_1", pinned_sha, read_only_mode: true)

        # Writable run creates isolated run ref
        assert {:ok, "refs/beam/runs/run_w_1"} =
                 Mirror.init_run_branch(mirror_path, "run_w_1", pinned_sha)

        # Read-only snapshot has zero .git directory and is chmod a-w
        assert {:ok, snap} = Mirror.export_readonly_snapshot(mirror_path, pinned_sha, snap_dir)
        assert snap.read_only == true
        assert snap.file_count >= 2
        refute File.exists?(Path.join(snap_dir, ".git"))
        assert File.exists?(Path.join(snap_dir, "lib/sample.ex"))

        {:ok, %File.Stat{mode: file_mode}} = File.stat(Path.join(snap_dir, "lib/sample.ex"))
        assert band(file_mode, 0o222) == 0

        # Add a second commit on a PR branch and test PR base/head resolution
        {:ok, head_sha} =
          GitFixture.commit_files(
            fixture.work_path,
            %{"lib/pr_change.ex" => "defmodule PRChange, do: def(ok, do: :ok)\n"},
            "PR commit"
          )

        assert :ok = GitFixture.create_branch(fixture.work_path, "pr-feature", head_sha)

        {:ok, _} =
          CLI.run_in_repo(fixture.work_path, ["push", "origin", "pr-feature"], read_only: false)

        assert :ok = Mirror.fetch(mirror_path)

        assert {:ok, pr_info} =
                 Mirror.resolve_pr_commits(
                   mirror_path,
                   "run_pr_1",
                   fixture.default_branch,
                   "pr-feature"
                 )

        assert pr_info.base_commit_sha == fixture.base_sha
        assert pr_info.head_commit_sha == head_sha
        assert pr_info.read_only_mode == true
        assert Mirror.push_disabled?(mirror_path)

        # Pinning commits works on non-bare local checkouts as well as bare mirrors
        assert {:ok, ^head_sha} = Mirror.pin_commit(fixture.work_path, "pr-feature")
      after
        _ = Mirror.cleanup_readonly_snapshot(snap_dir)
        _ = File.rm_rf(tmp)
        GitFixture.cleanup(fixture)
      end
    end

    test "rejects symlinks in PR commits during export_readonly_snapshot and sets GIT_CONFIG_GLOBAL=/dev/null in Git.CLI" do
      # Git.CLI always forces GIT_CONFIG_GLOBAL=/dev/null alongside GIT_CONFIG_NOSYSTEM=1
      env = CLI.sanitized_env(read_only: true)
      assert {~c"GIT_CONFIG_NOSYSTEM", ~c"1"} in env
      assert {~c"GIT_CONFIG_GLOBAL", ~c"/dev/null"} in env

      fixture = GitFixture.create_repo()
      tmp = unique_tmp("mirror_symlink")
      mirror_path = Path.join(tmp, "proj_sym.git")
      snap_dir = Path.join(tmp, "sym_snapshot")

      try do
        # Commit a symlink pointing outside the repository onto a PR branch
        sym_path = Path.join(fixture.work_path, "lib/leak_link")
        :ok = File.ln_s("/etc/hosts", sym_path)
        {:ok, _} = CLI.run_in_repo(fixture.work_path, ["add", "lib/leak_link"], read_only: false)

        {:ok, _} =
          CLI.run_in_repo(
            fixture.work_path,
            ["commit", "-m", "Add malicious symlink"],
            read_only: false,
            env: [
              {"GIT_AUTHOR_NAME", "Tester"},
              {"GIT_AUTHOR_EMAIL", "t@example.com"},
              {"GIT_COMMITTER_NAME", "Tester"},
              {"GIT_COMMITTER_EMAIL", "t@example.com"}
            ]
          )

        {:ok, sym_sha_out} = CLI.run_in_repo(fixture.work_path, ["rev-parse", "HEAD"])
        sym_sha = String.trim(sym_sha_out)

        {:ok, _} =
          CLI.run_in_repo(fixture.work_path, ["push", "origin", "HEAD:refs/heads/pr-sym"],
            read_only: false
          )

        {:ok, ^mirror_path} = Mirror.ensure_mirror(fixture.bare_path, mirror_path)

        assert {:error, {:unsafe_archive_link_entry, "lib/leak_link", :symlink}} =
                 Mirror.export_readonly_snapshot(mirror_path, sym_sha, snap_dir)

        refute File.exists?(snap_dir)
      after
        _ = Mirror.cleanup_readonly_snapshot(snap_dir)
        _ = File.rm_rf(tmp)
        GitFixture.cleanup(fixture)
      end
    end
  end

  # ---------------------------------------------------------------------------
  # 2. Worktree Isolation, Path Reservations, Symlink-Escape, CAS & Recovery
  # ---------------------------------------------------------------------------

  describe "Beam.Git.Worktree" do
    test "enforces edit-only creation, validates reserved paths, rejects out-of-bounds and symlink escapes" do
      fixture = GitFixture.create_repo()
      tmp = unique_tmp("worktree")
      mirror_path = Path.join(tmp, "proj.git")
      state_dir = Path.join(tmp, "state")

      try do
        {:ok, ^mirror_path} = Mirror.ensure_mirror(fixture.bare_path, mirror_path)
        {:ok, base_sha} = Mirror.pin_commit(mirror_path, fixture.default_branch)

        # Conditional worktree guards
        assert {:error, :worktree_only_for_edit_tasks} =
                 Worktree.create(mirror_path,
                   task_kind: :investigate,
                   run_id: "r1",
                   attempt_id: "a1",
                   state_dir: state_dir,
                   base_commit_sha: base_sha,
                   reserved_paths: ["lib"]
                 )

        assert {:error, :read_only_review_run} =
                 Worktree.create(mirror_path,
                   task_kind: :edit,
                   read_only_mode: true,
                   run_id: "r1",
                   attempt_id: "a1",
                   state_dir: state_dir,
                   base_commit_sha: base_sha,
                   reserved_paths: ["lib"]
                 )

        assert {:error, :empty_reserved_paths} =
                 Worktree.create(mirror_path,
                   task_kind: :edit,
                   run_id: "r1",
                   attempt_id: "a1",
                   state_dir: state_dir,
                   base_commit_sha: base_sha,
                   reserved_paths: []
                 )

        # Create valid worktree under <state_dir>/worktrees/<run_id>/<attempt_id>
        assert {:ok, wt} =
                 Worktree.create(mirror_path,
                   task_kind: :edit,
                   run_id: "run_1",
                   attempt_id: "att_1",
                   state_dir: state_dir,
                   base_commit_sha: base_sha,
                   reserved_paths: ["lib"]
                 )

        assert wt.worktree_path == Path.join([state_dir, "worktrees", "run_1", "att_1"])
        assert File.dir?(wt.worktree_path)

        # 1. Compliant edit inside reserved path `lib`
        File.write!(
          Path.join(wt.worktree_path, "lib/sample.ex"),
          "defmodule Sample, do: def(greeting, do: :fixed)\n"
        )

        assert {:ok, %{changed_paths: ["lib/sample.ex"]}} =
                 Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        # 2. Out-of-bounds edit outside `lib` MUST be rejected
        File.write!(Path.join(wt.worktree_path, "README.md"), "unauthorized change\n")

        assert {:error, {:path_reservation_violation, violation}} =
                 Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        assert "README.md" in violation.out_of_bounds

        # Revert README.md
        {:ok, _} = CLI.run_in_repo(wt.worktree_path, ["checkout", "--", "README.md"])
        assert {:ok, _} = Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        # 3. Symlink escape pointing outside worktree root MUST be rejected
        escape_link = Path.join(wt.worktree_path, "lib/escape_link")
        :ok = File.ln_s("/etc/hosts", escape_link)

        assert {:error, {:path_reservation_violation, sym_violation}} =
                 Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        assert Enum.any?(sym_violation.symlink_escapes, &(&1.reason == :escapes_worktree_root))
        File.rm!(escape_link)

        # 4. Relative symlink targeting unreserved file inside repo MUST be rejected
        rel_link = Path.join(wt.worktree_path, "lib/sneaky_readme")
        :ok = File.ln_s("../README.md", rel_link)

        assert {:error, {:path_reservation_violation, rel_violation}} =
                 Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        assert Enum.any?(rel_violation.symlink_escapes, &(&1.reason == :targets_unreserved_path))
        File.rm!(rel_link)

        # 5. Commit verified changes and test guarded CAS ref promotion
        assert {:ok, new_sha} =
                 Worktree.commit_verified_changes(wt.worktree_path, base_sha, ["lib"],
                   task_id: "task-1",
                   attempt_id: "att_1"
                 )

        assert CLI.valid_commit_sha?(new_sha)
        refute new_sha == base_sha

        {:ok, run_ref} = Mirror.init_run_branch(mirror_path, "run_1", base_sha)

        # CAS success with exact expected_old_sha
        assert {:ok, %{ref: ^run_ref, old_sha: ^base_sha, new_sha: ^new_sha}} =
                 Worktree.update_ref_cas(mirror_path, run_ref, new_sha, base_sha)

        # Stale OID CAS MUST fail with :cas_mismatch
        assert {:error, {:cas_mismatch, cas_info}} =
                 Worktree.update_ref_cas(mirror_path, run_ref, base_sha, base_sha)

        assert cas_info.expected_old_sha == base_sha
        assert cas_info.actual_sha == new_sha

        assert :ok = Worktree.remove(mirror_path, wt.worktree_path)
        refute File.exists?(wt.worktree_path)
      after
        _ = File.rm_rf(tmp)
        GitFixture.cleanup(fixture)
      end
    end

    test "captures bounded redacted dirty diff, detects stale index.lock, and reconciles crashed worktree" do
      Redactor.register_secret("dirty_worktree_secret_444")
      fixture = GitFixture.create_repo()
      tmp = unique_tmp("crash_wt")
      mirror_path = Path.join(tmp, "proj.git")
      state_dir = Path.join(tmp, "state")

      try do
        {:ok, ^mirror_path} = Mirror.ensure_mirror(fixture.bare_path, mirror_path)
        {:ok, base_sha} = Mirror.pin_commit(mirror_path, fixture.default_branch)

        {:ok, wt} =
          Worktree.create(mirror_path,
            task_kind: :edit,
            run_id: "run_crash",
            attempt_id: "att_crash",
            state_dir: state_dir,
            base_commit_sha: base_sha,
            reserved_paths: ["lib"]
          )

        File.write!(
          Path.join(wt.worktree_path, "lib/sample.ex"),
          "defmodule Sample, do: def(token, do: \"dirty_worktree_secret_444\")\n"
        )

        # Seed a stale index.lock inside the worktree's gitdir
        {:ok, wt_git_dir} = CLI.run_in_repo(wt.worktree_path, ["rev-parse", "--git-dir"])
        lock_file = Path.join(String.trim(wt_git_dir), "index.lock")
        File.write!(lock_file, "stale lock")

        assert {:ok, :discarded, rec} =
                 Worktree.reconcile_crashed_worktree(mirror_path, wt.worktree_path,
                   max_bytes: 4_096
                 )

        assert rec.removed == true
        assert rec.had_index_lock == true
        assert "lib/sample.ex" in rec.dirty_diff.dirty_files
        assert rec.dirty_diff.content =~ "[REDACTED]"
        refute rec.dirty_diff.content =~ "dirty_worktree_secret_444"
        refute File.exists?(wt.worktree_path)
        refute File.exists?(lock_file)
      after
        _ = File.rm_rf(tmp)
        GitFixture.cleanup(fixture)
      end
    end

    test "rejects pre-committed HEAD mismatch, case-folded .GIT/.gitmodules/.gitattributes, chained symlinks, symlink loops, and checks ancestry in reconcile_crashed_worktree" do
      # Case-insensitive git control path guards in normalize_path/1
      for bad_path <- [
            ".GIT/config",
            ".Gitmodules",
            ".gitattributes",
            "lib/.GIT/hooks/pre-commit",
            "sub/.gitattributes"
          ] do
        assert {:error, :git_control_path_not_allowed} = Worktree.normalize_path(bad_path)
      end

      fixture = GitFixture.create_repo()
      tmp = unique_tmp("wt_hardening")
      mirror_path = Path.join(tmp, "proj.git")
      state_dir = Path.join(tmp, "state")

      try do
        {:ok, ^mirror_path} = Mirror.ensure_mirror(fixture.bare_path, mirror_path)
        {:ok, base_sha} = Mirror.pin_commit(mirror_path, fixture.default_branch)

        {:ok, wt} =
          Worktree.create(mirror_path,
            task_kind: :edit,
            run_id: "run_h",
            attempt_id: "att_h",
            state_dir: state_dir,
            base_commit_sha: base_sha,
            reserved_paths: ["lib"]
          )

        # 1. Case-folded .Gitattributes / nested .git control tampering caught in validate_changes
        nested_git_attr = Path.join(wt.worktree_path, "lib/.Gitattributes")
        File.write!(nested_git_attr, "* filter=evil\n")

        assert {:error, {:path_reservation_violation, ctrl_v}} =
                 Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        assert "lib/.Gitattributes" in ctrl_v.control_file_violations
        File.rm!(nested_git_attr)

        # 2. Chained symlink defeating lexical Path.expand:
        # lib/dir_link -> /etc, lib/sneaky -> dir_link/../hosts
        dir_link = Path.join(wt.worktree_path, "lib/dir_link")
        sneaky_link = Path.join(wt.worktree_path, "lib/sneaky")
        :ok = File.ln_s("/etc/pam.d", dir_link)
        :ok = File.ln_s("dir_link/../hosts", sneaky_link)

        assert {:error, {:path_reservation_violation, chain_v}} =
                 Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        assert Enum.any?(
                 chain_v.symlink_escapes,
                 &(&1.path == "lib/sneaky" and &1.reason == :escapes_worktree_root)
               )

        File.rm!(sneaky_link)
        File.rm!(dir_link)

        # 3. Symlink loop fails closed with :symlink_loop
        loop_a = Path.join(wt.worktree_path, "lib/loop_a")
        loop_b = Path.join(wt.worktree_path, "lib/loop_b")
        :ok = File.ln_s("loop_b", loop_a)
        :ok = File.ln_s("loop_a", loop_b)

        assert {:error, {:path_reservation_violation, loop_v}} =
                 Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        assert Enum.any?(loop_v.symlink_escapes, &(&1.reason == :symlink_loop))
        File.rm!(loop_a)
        File.rm!(loop_b)

        # 4. Worker pre-committing out-of-bounds changes advances HEAD != base_commit_sha -> REJECTED
        File.write!(Path.join(wt.worktree_path, "README.md"), "smuggled commit\n")
        {:ok, _} = CLI.run_in_repo(wt.worktree_path, ["add", "README.md"], read_only: false)

        {:ok, _} =
          CLI.run_in_repo(
            wt.worktree_path,
            ["commit", "-m", "Worker smuggled commit"],
            read_only: false,
            env: [
              {"GIT_AUTHOR_NAME", "Rogue"},
              {"GIT_AUTHOR_EMAIL", "r@example.com"},
              {"GIT_COMMITTER_NAME", "Rogue"},
              {"GIT_COMMITTER_EMAIL", "r@example.com"}
            ]
          )

        assert {:error,
                {:head_commit_mismatch,
                 %{expected_base_sha: ^base_sha, actual_head_sha: rogue_sha}}} =
                 Worktree.verify_head_matches_base(wt.worktree_path, base_sha)

        refute rogue_sha == base_sha

        assert {:error,
                {:head_commit_mismatch,
                 %{expected_base_sha: ^base_sha, actual_head_sha: ^rogue_sha}}} =
                 Worktree.validate_changes(wt.worktree_path, base_sha, ["lib"])

        assert :ok = Worktree.remove(mirror_path, wt.worktree_path)

        # 5. reconcile_crashed_worktree checks ancestry when run_ref has moved past result_commit_sha
        {:ok, run_ref} = Mirror.init_run_branch(mirror_path, "run_anc", base_sha)

        {:ok, wt1} =
          Worktree.create(mirror_path,
            task_kind: :edit,
            run_id: "run_anc",
            attempt_id: "att_1",
            state_dir: state_dir,
            base_commit_sha: base_sha,
            reserved_paths: ["lib"]
          )

        File.write!(
          Path.join(wt1.worktree_path, "lib/sample.ex"),
          "defmodule Sample, do: def(v, do: 1)\n"
        )

        {:ok, sha1} = Worktree.commit_verified_changes(wt1.worktree_path, base_sha, ["lib"])
        {:ok, _} = Worktree.update_ref_cas(mirror_path, run_ref, sha1, base_sha)

        # Advance run_ref with a second commit on top of sha1 while wt1 still sits on disk
        {:ok, wt2} =
          Worktree.create(mirror_path,
            task_kind: :edit,
            run_id: "run_anc",
            attempt_id: "att_2",
            state_dir: state_dir,
            base_commit_sha: sha1,
            reserved_paths: ["lib"]
          )

        File.write!(
          Path.join(wt2.worktree_path, "lib/sample.ex"),
          "defmodule Sample, do: def(v, do: 2)\n"
        )

        {:ok, sha2} = Worktree.commit_verified_changes(wt2.worktree_path, sha1, ["lib"])
        {:ok, _} = Worktree.update_ref_cas(mirror_path, run_ref, sha2, sha1)
        :ok = Worktree.remove(mirror_path, wt2.worktree_path)

        # Reconciling wt1 recognizes sha1 is an ancestor of current run_ref (sha2) -> :already_promoted!
        assert {:ok, :already_promoted, %{ref: ^run_ref, commit_sha: ^sha1, removed: true}} =
                 Worktree.reconcile_crashed_worktree(mirror_path, wt1.worktree_path,
                   run_ref: run_ref,
                   result_commit_sha: sha1
                 )

        refute File.exists?(wt1.worktree_path)
      after
        _ = File.rm_rf(tmp)
        GitFixture.cleanup(fixture)
      end
    end
  end

  # ---------------------------------------------------------------------------
  # 3. Pre-Push Production-Reachability Safety Evaluation
  # ---------------------------------------------------------------------------

  describe "Beam.Git.Safety" do
    test "fails safe on unknown, yes, read_only_mode, protected patterns, and wrong branch prefix" do
      base_policy = %{
        pr_automation_reaches_prod: "no",
        safe_publish_branch_prefix: "beam/",
        production_branch_patterns_json: ~s(["main","master","prod/*","release/*"])
      }

      # 1. Explicit "no" + draft + safe prefix + non-protected -> ALLOWED
      assert {:ok,
              %Decision{
                allowed: true,
                delivery_mode: :remote_draft_pr,
                target_branch: "beam/fix-1"
              }} =
               Safety.evaluate(base_policy, %{target_branch: "beam/fix-1", draft: true})

      # 2. "unknown" -> blocked, defaults to local branch delivery
      assert {:error, :production_reachability_uncertain,
              %Decision{
                allowed: false,
                delivery_mode: :local_branch_only,
                local_branch: "refs/heads/beam/run-1"
              }} =
               Safety.evaluate(%{base_policy | pr_automation_reaches_prod: "unknown"}, %{
                 target_branch: "beam/fix-1",
                 run_id: "run-1"
               })

      # 3. Missing / nil -> blocked fail-safe
      assert {:error, :production_reachability_uncertain,
              %Decision{delivery_mode: :local_branch_only}} =
               Safety.evaluate(%{}, %{target_branch: "beam/fix-1"})

      # 4. "yes" -> blocked, local branch delivery
      assert {:error, :production_automation_reaches_prod,
              %Decision{delivery_mode: :local_branch_only}} =
               Safety.evaluate(%{base_policy | pr_automation_reaches_prod: "yes"}, %{
                 target_branch: "beam/fix-1"
               })

      # 5. read_only_mode -> unconditionally blocked (no local branch delivery either)
      assert {:error, :read_only_mode,
              %Decision{allowed: false, delivery_mode: :blocked, local_branch: nil}} =
               Safety.evaluate(base_policy, %{target_branch: "beam/fix-1", read_only_mode: true})

      # 6. Non-draft PR -> blocked
      assert {:error, :draft_pr_required, %Decision{delivery_mode: :local_branch_only}} =
               Safety.evaluate(base_policy, %{target_branch: "beam/fix-1", draft: false})

      # 7. Unsafe branch prefix -> blocked
      assert {:error, :unsafe_branch_prefix, %Decision{delivery_mode: :local_branch_only}} =
               Safety.evaluate(base_policy, %{target_branch: "feature/fix-1"})

      # 8. Protected pattern matching even under prefix -> blocked
      strict_policy = %{
        base_policy
        | production_branch_patterns_json: ~s(["main","beam/prod-*","release/*"])
      }

      assert {:error, :protected_branch_pattern, %Decision{matched_patterns: ["beam/prod-*"]}} =
               Safety.evaluate(strict_policy, %{target_branch: "beam/prod-hotfix"})

      # 9. Malformed JSON -> fail-closed
      assert {:error, :invalid_production_branch_patterns,
              %Decision{delivery_mode: :local_branch_only}} =
               Safety.evaluate(%{base_policy | production_branch_patterns_json: "{bad json"}, %{
                 target_branch: "beam/fix-1"
               })

      # 10. Empty "[]" patterns MUST STILL enforce mandatory baseline protected patterns
      for {prefix, branch} <- [
            {"main", "main"},
            {"master", "master"},
            {"prod/", "prod/hotfix"},
            {"production-", "production-release"},
            {"release/", "release/1.0"}
          ] do
        empty_pat_policy = %{
          pr_automation_reaches_prod: "no",
          safe_publish_branch_prefix: if(prefix in ["main", "master"], do: "", else: prefix),
          production_branch_patterns_json: "[]"
        }

        if prefix not in ["main", "master"] do
          assert {:error, :protected_branch_pattern, %Decision{delivery_mode: :local_branch_only}} =
                   Safety.evaluate(empty_pat_policy, %{target_branch: branch})
        end
      end

      assert {:ok, parsed_empty} = Safety.parse_patterns("[]")
      assert "main" in parsed_empty
      assert "master" in parsed_empty
      assert "prod*" in parsed_empty
      assert "production*" in parsed_empty
      assert "release/*" in parsed_empty
    end
  end

  # ---------------------------------------------------------------------------
  # 4. Publisher Behaviour & FakeProvider Idempotency / Fault Injection
  # ---------------------------------------------------------------------------

  describe "Beam.Git.Publisher & Beam.Git.FakeProvider" do
    test "supports idempotent PR lookup, crash-after-pr-accept recovery without duplicates, and fault injection" do
      assert Publisher.adapter() == Beam.Git.FakeProvider

      {:ok, provider} = FakeProvider.start_link(name: nil)
      opts = [server: provider]
      repo = "demo/pricing-service"
      head_sha = String.duplicate("b", 40)
      head_branch = "beam/pricing-fix"
      base_branch = "main"
      idem_key = Publisher.idempotency_key("run-42", head_sha, repo, base_branch)

      assert byte_size(idem_key) == 64

      # 6-arity idempotency_key includes head_branch so retrying with a new target_branch gets a distinct key
      branch_key_a =
        Publisher.idempotency_key("run-42", head_sha, repo, base_branch, "draft_pr", "beam/fix-a")

      branch_key_b =
        Publisher.idempotency_key("run-42", head_sha, repo, base_branch, "draft_pr", "beam/fix-b")

      assert byte_size(branch_key_a) == 64
      refute branch_key_a == branch_key_b
      refute branch_key_a == idem_key

      # Initial lookup finds nothing
      assert {:ok, :not_found} =
               Publisher.find_existing_pr(
                 repo,
                 %{
                   idempotency_key: idem_key,
                   head_branch: head_branch,
                   head_sha: head_sha,
                   base_branch: base_branch
                 },
                 opts
               )

      # Inject :prod_automation_detected on push -> push_count remains 0
      :ok = FakeProvider.inject_fault(:prod_automation_detected, server: provider)

      assert {:error, :prod_automation_detected} =
               Publisher.push_branch(
                 repo,
                 %{remote_branch: head_branch, head_sha: head_sha},
                 opts
               )

      assert FakeProvider.push_count(provider) == 0

      # Inject :push_conflict then :provider_timeout
      :ok = FakeProvider.inject_fault(:push_conflict, server: provider)

      assert {:error, :push_conflict} =
               Publisher.push_branch(
                 repo,
                 %{remote_branch: head_branch, head_sha: head_sha},
                 opts
               )

      :ok = FakeProvider.inject_fault(:provider_timeout, server: provider)

      assert {:error, :provider_timeout} =
               Publisher.push_branch(
                 repo,
                 %{remote_branch: head_branch, head_sha: head_sha},
                 opts
               )

      # Clean push succeeds
      assert {:ok, %{remote_branch: ^head_branch, head_sha: ^head_sha}} =
               Publisher.push_branch(
                 repo,
                 %{remote_branch: head_branch, head_sha: head_sha},
                 opts
               )

      assert FakeProvider.push_count(provider) == 1

      # Inject :crash_after_pr_accept -> caller crashes AFTER provider accepts PR #42
      :ok = FakeProvider.inject_fault(:crash_after_pr_accept, server: provider)

      pr_spec = %{
        idempotency_key: idem_key,
        head_branch: head_branch,
        head_sha: head_sha,
        base_branch: base_branch,
        title: "Fix off-by-one pricing discount",
        body: "Verified by frozen reproducer.",
        draft: true
      }

      assert {:crash_after_pr_accept, 42} =
               catch_exit(Publisher.create_draft_pr(repo, pr_spec, opts))

      assert FakeProvider.create_pr_count(provider) == 1

      # Recovery sequence runs find_existing_pr FIRST -> restores exact PR #42 with 0 duplicates!
      assert {:ok,
              %PRIdentity{
                number: 42,
                draft: true,
                head_sha: ^head_sha,
                idempotency_key: ^idem_key
              } = restored} =
               Publisher.find_existing_pr(
                 repo,
                 %{idempotency_key: idem_key, head_sha: head_sha},
                 opts
               )

      assert restored.body =~ "Beam-Idempotency-Key: #{idem_key}"

      # Also indexed by (head_branch, head_sha) without idempotency_key
      assert {:ok, %PRIdentity{number: 42}} =
               Publisher.find_existing_pr(
                 repo,
                 %{head_branch: head_branch, head_sha: head_sha},
                 opts
               )

      # Different head_sha does NOT match stale PR
      assert {:ok, :not_found} =
               Publisher.find_existing_pr(
                 repo,
                 %{head_branch: head_branch, head_sha: String.duplicate("c", 40)},
                 opts
               )

      assert FakeProvider.create_pr_count(provider) == 1
      GenServer.stop(provider)
    end
  end
end
