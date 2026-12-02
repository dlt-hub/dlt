import os
from git import GitCommandError, RepositoryDirtyError, GitError
import pytest

from dlt.common.storages import FileStorage
from dlt.common.libs.git import (
    check_ref_name,
    clone_repo,
    ensure_remote_head,
    git_custom_key_command,
    get_fresh_repo_files,
    get_origin,
    get_repo,
    is_dirty,
    is_clean_and_synced,
    is_head_detached,
)

from tests.utils import test_storage, skipifwindows
from tests.libs.utils import decode_b64b64
from tests.common.utils import load_secret, modify_and_commit_file, restore_secret_storage_path


AWESOME_REPO = "https://github.com/sindresorhus/awesome.git"
JAFFLE_SHOP_REPO = "https://github.com/dbt-labs/jaffle_shop.git"
PRIVATE_REPO = "git@github.com:scale-vector/rasa_bot_experiments.git"
PRIVATE_REPO_WITH_ACCESS = "git@github.com:scale-vector/test_private_repo.git"
CONTEXT_REPO = "https://github.com/dlt-hub/dlthub-ai-harness.git"
REUSE_MARKER = os.path.join(".git", "dlt_reuse_marker")
"""A file in `.git` that survives only while a clone is reused."""


def test_ssh_key_context() -> None:
    secret = decode_b64b64(load_secret("deploy-key-b64-b64"))
    with git_custom_key_command(secret) as git_command:
        assert len(git_command) > 0
        file_path = git_command.split(" ")[-1]
        assert os.path.isfile(file_path.strip('"'))
    # deleted out of context
    assert not os.path.isfile(file_path)


def test_no_ssh_key_context() -> None:
    with git_custom_key_command(None) as git_command:
        assert git_command == 'ssh -o "StrictHostKeyChecking accept-new"'


def test_clone(test_storage: FileStorage) -> None:
    repo_path = test_storage.make_full_path("awesome_repo")
    # clone a small public repo
    clone_repo(AWESOME_REPO, repo_path, with_git_command=None).close()
    assert test_storage.has_folder("awesome_repo")
    # make sure directory clean
    ensure_remote_head(repo_path, with_git_command=None)


def test_clone_with_commit_id(test_storage: FileStorage) -> None:
    repo_path = test_storage.make_full_path("awesome_repo")
    # clone a small public repo
    clone_repo(
        AWESOME_REPO,
        repo_path,
        with_git_command=None,
        branch="7f88000be2d4f265c83465fec4b0b3613af347dd",
    ).close()
    assert test_storage.has_folder("awesome_repo")
    # cannot pull detached head
    with pytest.raises(GitError):
        ensure_remote_head(
            repo_path, branch="7f88000be2d4f265c83465fec4b0b3613af347dd", with_git_command=None
        )


def test_is_head_detached(test_storage: FileStorage) -> None:
    """A tag or a commit checked out in a clone detaches its HEAD, a branch does not."""
    from git import Repo

    location = "https://example.com/org/harness.git"
    working_dir = test_storage.make_full_path("repos")
    assert is_head_detached(location, working_dir) is False
    clone_path = os.path.join(working_dir, "harness")
    with Repo.init(clone_path) as repo:
        repo.index.commit("init")
        repo.create_tag("v1")
        repo.create_head("feat")
        repo.git.checkout("feat")
        assert is_head_detached(location, working_dir) is False
        repo.git.checkout("v1")
        assert is_head_detached(location, working_dir) is True
        repo.git.checkout(repo.head.commit.hexsha)
        assert is_head_detached(location, working_dir) is True
    # a local folder is not a clone
    assert is_head_detached(clone_path, working_dir) is False


def test_clone_with_wrong_branch(test_storage: FileStorage) -> None:
    repo_path = test_storage.make_full_path("awesome_repo")
    # clone a small public repo
    with pytest.raises(GitCommandError):
        clone_repo(AWESOME_REPO, repo_path, with_git_command=None, branch="wrong_branch")


@pytest.mark.skip("disabled due github locking the key because found in a public repo")
def test_clone_with_deploy_key_access_denied(test_storage: FileStorage) -> None:
    secret = decode_b64b64(load_secret("deploy_key_b64_b64"))
    repo_path = test_storage.make_full_path("private_repo")
    with git_custom_key_command(secret) as git_command:
        with pytest.raises(GitCommandError):
            clone_repo(PRIVATE_REPO, repo_path, with_git_command=git_command)


@pytest.mark.skip("disabled due github locking the key because found in a public repo")
@skipifwindows
def test_clone_with_deploy_key(test_storage: FileStorage) -> None:
    secret = decode_b64b64(load_secret("deploy_key_b64_b64"))
    repo_path = test_storage.make_full_path("private_repo_access")
    with git_custom_key_command(secret) as git_command:
        clone_repo(PRIVATE_REPO_WITH_ACCESS, repo_path, with_git_command=git_command).close()
        ensure_remote_head(repo_path, with_git_command=git_command)


@pytest.mark.skip("disabled due github locking the key because found in a public repo")
@skipifwindows
def test_repo_status_update(test_storage: FileStorage) -> None:
    secret = decode_b64b64(load_secret("deploy_key_b64_b64"))
    repo_path = test_storage.make_full_path("private_repo_access")
    with git_custom_key_command(secret) as git_command:
        clone_repo(PRIVATE_REPO_WITH_ACCESS, repo_path, with_git_command=git_command).close()
        # modify README.md
        readme_path, _ = modify_and_commit_file(repo_path, "README.md")
        assert test_storage.has_file(readme_path)
        with pytest.raises(RepositoryDirtyError):
            ensure_remote_head(repo_path, with_git_command=git_command)


def test_fresh_repo_files_branch_change(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path, branch="gh-pages")
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.active_branch.name == "gh-pages"
        assert not is_dirty(repo)
        assert is_clean_and_synced(repo)
    # change to main
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path, branch="main")
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.active_branch.name == "main"
        assert not is_dirty(repo)
        assert is_clean_and_synced(repo)


def test_sparse_checkout(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path, path="tools")
    assert repo_storage.has_folder("tools")
    # only tools present
    assert len(repo_storage.list_folder_dirs(".")) == 2  # .git tools
    # the external repo adds tools over time, so the test asserts only that the folder has files
    assert len(repo_storage.list_folder_files("tools")) > 0
    repo_storage.save(REUSE_MARKER, "")

    # checkout the other one
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path, path="workbench")
    assert repo_storage.has_folder("workbench")
    assert len(repo_storage.list_folder_dirs(".")) == 2  # .git workbench

    # unknown path in case repo is already cloned and checkout was done
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path, path="__unknown")
    assert not repo_storage.has_folder("__unknown")
    assert len(repo_storage.list_folder_dirs(".")) == 1  # .git

    # all paths were checked out in the first clone
    assert repo_storage.has_file(REUSE_MARKER)


@pytest.mark.parametrize("branch", ["master", None], ids=["explicit-master", "default-branch"])
def test_sparse_checkout_branch_change(test_storage: FileStorage, branch: str) -> None:
    # a sparse clone fetches a branch that is not the default one
    repo_storage = get_fresh_repo_files(
        CONTEXT_REPO, test_storage.storage_path, branch="devel", path="workbench"
    )
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.active_branch.name == "devel"
        assert is_clean_and_synced(repo)
    repo_storage.save(REUSE_MARKER, "")

    # the same clone moves to master
    repo_storage = get_fresh_repo_files(
        CONTEXT_REPO, test_storage.storage_path, branch=branch, path="workbench"
    )
    assert repo_storage.has_file(REUSE_MARKER)
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.active_branch.name == "master"
        assert is_clean_and_synced(repo)
    assert sorted(os.path.basename(d) for d in repo_storage.list_folder_dirs(".")) == [
        ".git",
        "workbench",
    ]


def test_sparse_checkout_commit_id(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path, path="workbench")
    with get_repo(repo_storage.storage_path) as repo:
        commit_id = repo.head.commit.parents[0].hexsha

    # a detached head cannot pull, so the commit is checked out in a new clone
    repo_storage = get_fresh_repo_files(
        CONTEXT_REPO, test_storage.storage_path, branch=commit_id, path="workbench"
    )
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.head.is_detached
        assert repo.head.commit.hexsha == commit_id
    assert sorted(os.path.basename(d) for d in repo_storage.list_folder_dirs(".")) == [
        ".git",
        "workbench",
    ]


def test_fresh_repo_files_reclones_other_origin(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path, path="workbench")
    repo_storage.save(REUSE_MARKER, "")

    # another url with the same repo name, for example a fork, is cloned again
    other_url = "https://github.com/dlt-hub/dlthub-ai-harness"
    repo_storage = get_fresh_repo_files(other_url, test_storage.storage_path, path="workbench")
    assert not repo_storage.has_file(REUSE_MARKER)
    with get_repo(repo_storage.storage_path) as repo:
        assert get_origin(repo) == other_url
        repo.git.remote("remove", "origin")
    repo_storage.save(REUSE_MARKER, "")

    # a clone without origin is cloned again
    repo_storage = get_fresh_repo_files(other_url, test_storage.storage_path, path="workbench")
    assert not repo_storage.has_file(REUSE_MARKER)
    with get_repo(repo_storage.storage_path) as repo:
        assert get_origin(repo) == other_url


def test_sparse_checkout_path_not_exist_on_clone(test_storage: FileStorage) -> None:
    # unknown path before first checkout
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path, path="__unknown")
    assert not repo_storage.has_folder("__unknown")
    assert len(repo_storage.list_folder_dirs(".")) == 1  # .git


def test_sparse_and_full_clone_replace_each_other(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path)
    assert len(repo_storage.list_folder_dirs(".")) > 2

    # a full clone is replaced by a sparse one
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path, path="workbench")
    assert sorted(os.path.basename(d) for d in repo_storage.list_folder_dirs(".")) == [
        ".git",
        "workbench",
    ]

    # and back
    repo_storage = get_fresh_repo_files(CONTEXT_REPO, test_storage.storage_path)
    assert len(repo_storage.list_folder_dirs(".")) > 2


def test_fresh_repo_files_branch_change_to_default(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path, branch="gh-pages")
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.active_branch.name == "gh-pages"
        assert not is_dirty(repo)
        assert is_clean_and_synced(repo)
    # change to main
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path)
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.active_branch.name == "main"
        assert not is_dirty(repo)
        assert is_clean_and_synced(repo)


def test_refresh_repo_files_local_mod(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path, branch="main")
    with get_repo(repo_storage.storage_path) as repo:
        origin_head_sha = repo.head.commit.hexsha
        repo_storage.save("addition.py", "# new file")
        assert is_dirty(repo)
        assert not is_clean_and_synced(repo)
        repo.index.add("addition.py")
        commit = repo.index.commit("mod mod mod")
        assert commit.hexsha == repo.head.commit.hexsha
        assert not is_dirty(repo)
        assert not is_clean_and_synced(repo)
    # get repo as local folder
    repo_storage = get_fresh_repo_files(repo_storage.storage_path, None)
    with get_repo(repo_storage.storage_path) as repo:
        # we are in non-synced state, folder does not refresh not clean
        assert commit.hexsha == repo.head.commit.hexsha
    # this should reset to the origin
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path, branch="main")
    with get_repo(repo_storage.storage_path) as repo:
        assert origin_head_sha == repo.head.commit.hexsha


def test_refresh_repo_files_ff(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path)
    with get_repo(repo_storage.storage_path) as repo:
        origin_head_sha = repo.head.commit.hexsha
        # check out abc8bb09858130d6867121c74864ec00ef4d531f
        repo.git.reset("abc8bb09858130d6867121c74864ec00ef4d531f", "--hard")
        assert repo.head.commit.hexsha == "abc8bb09858130d6867121c74864ec00ef4d531f"
    # fast forward
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path)
    with get_repo(repo_storage.storage_path) as repo:
        assert origin_head_sha == repo.head.commit.hexsha


def test_refresh_repo_files_conflict(test_storage: FileStorage) -> None:
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path)
    with get_repo(repo_storage.storage_path) as repo:
        origin_head_sha = repo.head.commit.hexsha
        # check out abc8bb09858130d6867121c74864ec00ef4d531f
        repo.git.reset("abc8bb09858130d6867121c74864ec00ef4d531f", "--hard")
        assert repo.head.commit.hexsha == "abc8bb09858130d6867121c74864ec00ef4d531f"
        # modify detached head
        repo_storage.save("readme.md", "# new file")
        repo.index.add("readme.md")
        repo.index.commit("mod mod mod")
    # this should reset to the origin
    repo_storage = get_fresh_repo_files(AWESOME_REPO, test_storage.storage_path)
    with get_repo(repo_storage.storage_path) as repo:
        assert origin_head_sha == repo.head.commit.hexsha


@pytest.mark.parametrize(
    "ref",
    [None, "", "devel", "feat/my-branch", "v1.2.3", "0123abcd"],
    ids=["none", "empty", "branch", "branch-with-slash", "tag", "commit"],
)
def test_check_ref_name_takes_valid_names(ref: str) -> None:
    check_ref_name(ref)


@pytest.mark.parametrize(
    "ref",
    ["--orphan=x", "-f", "feat branch", "v1\n"],
    ids=["option", "short-option", "space", "newline"],
)
def test_check_ref_name_refuses_before_git_runs(test_storage: FileStorage, ref: str) -> None:
    with pytest.raises(ValueError, match="is not a valid name of a git branch"):
        check_ref_name(ref)
    with pytest.raises(ValueError):
        clone_repo("file:///no/such/repo", test_storage.make_full_path("refused"), branch=ref)
    assert not test_storage.has_folder("refused")
