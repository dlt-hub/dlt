import os
from pathlib import Path
from typing import Iterator
from git import GitCommandError, RepositoryDirtyError, GitError, Repo
import pytest

from dlt.common.storages import FileStorage
from dlt.common.libs.git import (
    check_ref_name,
    clone_repo,
    ensure_remote_head,
    git_custom_key_command,
    get_fresh_repo_files,
    get_head_commit,
    get_origin,
    get_repo,
    is_dirty,
    is_clean_and_synced,
    is_git_url,
    is_head_detached,
    redact_url,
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
LOCAL_ORIGIN_URL = "https://example.com/dlt-hub/local_origin.git"
"""Url of the bare repo of `local_origin`, git rewrites it to the local path."""


def _push_file(work: Repo, file_name: str, content: str) -> str:
    """Commits `file_name` with `content` in `work`, pushes the branch and returns the commit sha."""
    os.makedirs(os.path.join(work.working_dir, os.path.dirname(file_name)), exist_ok=True)
    with open(os.path.join(work.working_dir, file_name), "w", encoding="utf-8") as f:
        f.write(content)
    work.index.add([file_name])
    commit = work.index.commit(f"change {file_name}")
    work.git.push("origin", work.active_branch.name)
    return commit.hexsha


@pytest.fixture
def local_origin(test_storage: FileStorage) -> Iterator[Repo]:
    """A working repo that pushes to a bare repo cloned from `LOCAL_ORIGIN_URL`.

    `main` has `README.md` and `models/model.sql`, tag `v1` points to its head.
    """
    origin_path = test_storage.make_full_path("local_origin.git")
    with Repo.init(origin_path, bare=True, initial_branch="main") as origin:
        # lets a sparse clone skip blobs, like github does
        origin.git.config("uploadpack.allowFilter", "true")
    os.environ["GIT_CONFIG_COUNT"] = "1"
    os.environ["GIT_CONFIG_KEY_0"] = f"url.{Path(origin_path).as_uri()}.insteadOf"
    os.environ["GIT_CONFIG_VALUE_0"] = LOCAL_ORIGIN_URL
    with Repo.init(test_storage.make_full_path("local_work"), initial_branch="main") as work:
        work.create_remote("origin", origin_path)
        _push_file(work, "README.md", "readme")
        _push_file(work, os.path.join("models", "model.sql"), "select 1")
        work.create_tag("v1")
        work.git.push("origin", "v1")
        yield work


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
    # a detached head is not pulled
    ensure_remote_head(
        repo_path, branch="7f88000be2d4f265c83465fec4b0b3613af347dd", with_git_command=None
    )
    with get_repo(repo_path) as repo:
        assert repo.head.is_detached
        assert repo.head.commit.hexsha == "7f88000be2d4f265c83465fec4b0b3613af347dd"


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
    repo_storage.save(REUSE_MARKER, "")

    # the commit is checked out in the same clone
    repo_storage = get_fresh_repo_files(
        CONTEXT_REPO, test_storage.storage_path, branch=commit_id, path="workbench"
    )
    assert repo_storage.has_file(REUSE_MARKER)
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
        # unless untracked files are ignored
        assert not is_dirty(repo, untracked_files=False)
        assert is_clean_and_synced(repo, untracked_files=False)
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


@pytest.mark.parametrize("path", [None, "models"], ids=["full", "sparse"])
@pytest.mark.parametrize("ref_type", ["tag", "commit"])
def test_fresh_repo_files_reuses_detached_clone(
    test_storage: FileStorage, local_origin: Repo, ref_type: str, path: str
) -> None:
    """A tag or a commit reuses the clone, also when origin got it after the clone."""
    working_dir = test_storage.make_full_path("repos")
    v1_sha = local_origin.head.commit.hexsha
    ref = "v1" if ref_type == "tag" else v1_sha
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir, branch=ref, path=path)
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.head.is_detached
        assert repo.head.commit.hexsha == v1_sha
        assert is_clean_and_synced(repo)
    repo_storage.save(REUSE_MARKER, "")

    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir, branch=ref, path=path)
    assert repo_storage.has_file(REUSE_MARKER)

    # a tag and a commit pushed after the clone are fetched into the same clone
    v2_sha = _push_file(local_origin, os.path.join("models", "model.sql"), "select 2")
    local_origin.create_tag("v2")
    local_origin.git.push("origin", "v2")
    ref = "v2" if ref_type == "tag" else v2_sha
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir, branch=ref, path=path)
    assert repo_storage.has_file(REUSE_MARKER)
    assert repo_storage.load(os.path.join("models", "model.sql")) == "select 2"
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.head.is_detached
        assert repo.head.commit.hexsha == v2_sha


def test_fresh_repo_files_ignores_untracked_files(
    test_storage: FileStorage, local_origin: Repo
) -> None:
    """Files that `dbt deps` writes into a clone do not replace it when untracked files are
    ignored, a modified tracked file does."""
    working_dir = test_storage.make_full_path("repos")

    def _write_dbt_deps_files(repo_storage: FileStorage) -> None:
        repo_storage.save(REUSE_MARKER, "")
        repo_storage.create_folder("dbt_packages", exists_ok=True)
        repo_storage.save(os.path.join("dbt_packages", "dbt_project.yml"), "name: dbt_utils")
        repo_storage.save("package-lock.yml", "packages: []")

    # by default, untracked files make the clone dirty: it is cloned anew
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir)
    _write_dbt_deps_files(repo_storage)
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir)
    assert not repo_storage.has_file(REUSE_MARKER)

    _write_dbt_deps_files(repo_storage)
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir, untracked_files=False)
    assert repo_storage.has_file(REUSE_MARKER)
    assert repo_storage.has_file("package-lock.yml")

    repo_storage.save("README.md", "modified readme")
    with pytest.raises(RepositoryDirtyError):
        ensure_remote_head(
            repo_storage.storage_path, origin_url=LOCAL_ORIGIN_URL, untracked_files=False
        )
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir, untracked_files=False)
    assert not repo_storage.has_file(REUSE_MARKER)
    assert not repo_storage.has_file("package-lock.yml")
    assert repo_storage.load("README.md") == "readme"


def test_fresh_repo_files_pulls_branch(test_storage: FileStorage, local_origin: Repo) -> None:
    working_dir = test_storage.make_full_path("repos")
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir, branch="main")
    repo_storage.save(REUSE_MARKER, "")

    main_sha = _push_file(local_origin, "README.md", "main readme")
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir, branch="main")
    assert repo_storage.has_file(REUSE_MARKER)
    assert repo_storage.load("README.md") == "main readme"
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.active_branch.name == "main"
        assert repo.head.commit.hexsha == main_sha
        assert is_clean_and_synced(repo)

    # a branch pushed after the clone is fetched into the same clone
    local_origin.git.checkout("-b", "feat")
    feat_sha = _push_file(local_origin, "README.md", "feat readme")
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, working_dir, branch="feat")
    assert repo_storage.has_file(REUSE_MARKER)
    with get_repo(repo_storage.storage_path) as repo:
        assert repo.active_branch.name == "feat"
        assert repo.head.commit.hexsha == feat_sha
        assert is_clean_and_synced(repo)


def test_get_head_commit(local_origin: Repo) -> None:
    repo_path = str(local_origin.working_dir)
    v1_sha = local_origin.head.commit.hexsha
    main_sha = _push_file(local_origin, "README.md", "main readme")
    assert get_head_commit(repo_path) == main_sha
    local_origin.git.checkout("v1")
    assert get_head_commit(repo_path) == v1_sha


def test_ensure_remote_head_redacts_origin_url(
    test_storage: FileStorage, local_origin: Repo
) -> None:
    repo_storage = get_fresh_repo_files(LOCAL_ORIGIN_URL, test_storage.make_full_path("repos"))
    with pytest.raises(GitError) as git_error:
        ensure_remote_head(
            repo_storage.storage_path,
            origin_url="https://ghp_secret@example.com/fork/local_origin.git",
        )
    assert "https://***@example.com/fork/local_origin.git" in str(git_error.value)
    assert "ghp_secret" not in str(git_error.value)


@pytest.mark.parametrize(
    "url,expected",
    [
        ("https://ghp_secret@github.com/org/repo.git", "https://***@github.com/org/repo.git"),
        (
            "https://x-access-token:ghs_secret@github.com/org/repo.git",
            "https://***@github.com/org/repo.git",
        ),
        ("ssh://deploy:secret@example.com/org/repo.git", "ssh://***@example.com/org/repo.git"),
        ("git@github.com:org/repo.git", "git@github.com:org/repo.git"),
        ("ssh://git@github.com/org/repo.git", "ssh://git@github.com/org/repo.git"),
        (AWESOME_REPO, AWESOME_REPO),
        ("/home/user/dbt/shop", "/home/user/dbt/shop"),
        ("https://[::1/org/repo.git", "https://[::1/org/repo.git"),
    ],
    ids=[
        "token-user",
        "user-password",
        "ssh-user-password",
        "ssh",
        "ssh-url",
        "no-userinfo",
        "local-folder",
        "unparsable",
    ],
)
def test_redact_url(url: str, expected: str) -> None:
    assert redact_url(url) == expected


@pytest.mark.parametrize(
    "location,expected",
    [
        (AWESOME_REPO, True),
        (PRIVATE_REPO, True),
        ("https://ghp_secret@github.com/org/repo.git", True),
        (LOCAL_ORIGIN_URL, True),
        ("/home/user/dbt/shop", False),
        (os.path.join("dbt", "shop"), False),
        ("", False),
    ],
    ids=[
        "https",
        "ssh",
        "https-token",
        "local-origin",
        "absolute-folder",
        "relative-folder",
        "empty",
    ],
)
def test_is_git_url(location: str, expected: bool) -> None:
    assert is_git_url(location) is expected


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
