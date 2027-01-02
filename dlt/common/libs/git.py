import os
import tempfile
import giturlparse
from typing import Iterator, Optional, TYPE_CHECKING
from contextlib import contextmanager
from urllib.parse import urlsplit

from dlt.common.exceptions import MissingDependencyException
from dlt.common.storages import FileStorage
from dlt.common.utils import uniq_id
from dlt.common.typing import Any


# NOTE: never import git module directly as it performs a check if the git command is available and raises ImportError
if TYPE_CHECKING:
    from git import Repo
else:
    Repo = Any


def _import_git() -> None:
    try:
        import git
    except ModuleNotFoundError:
        raise MissingDependencyException(
            "git repository helpers",
            ["gitpython>=3.1.29"],
            "Install PythonGit to work with git repositories.",
        )


SSH_URL_SCHEMES = ("ssh", "git+ssh", "ssh+git")
"""Url schemes where the user in the userinfo is an ssh user, not a token"""


def is_git_url(location: str) -> bool:
    """Tells if `location` is a url of a git repository and not a local folder.

    Args:
        location: A repository url or a local folder.

    Returns:
        bool: True when `location` is a git url.
    """
    return bool(giturlparse.parse(location, check_domain=False).valid)


def redact_url(url: str) -> str:
    """Replaces the password or the token in the userinfo of `url` with `***`.

    The user of an ssh url, ie. `git` in `git@github.com:org/repo.git`, is kept.

    Args:
        url: A repository url.

    Returns:
        str: `url` without the secret. `url` as it is when it has no secret or cannot be parsed.
    """
    try:
        parts = urlsplit(url)
        userinfo = parts.netloc.rpartition("@")[0]
        if not userinfo:
            return url
        if parts.scheme.lower() in SSH_URL_SCHEMES and not parts.password:
            return url
        # userinfo follows the scheme, so its first occurrence is in the netloc
        return url.replace(userinfo + "@", "***@", 1)
    except ValueError:
        return url


@contextmanager
def git_custom_key_command(private_key: Optional[str]) -> Iterator[str]:
    if private_key:
        key_file = tempfile.mktemp(prefix=uniq_id())
        with open(key_file, "w", encoding="utf-8") as f:
            f.write(private_key)
        try:
            # permissions so SSH does not complain
            os.chmod(key_file, 0o600)
            yield 'ssh -o "StrictHostKeyChecking accept-new" -i "%s"' % key_file.replace(
                "\\", "\\\\"
            )
        finally:
            os.remove(key_file)
    else:
        yield 'ssh -o "StrictHostKeyChecking accept-new"'


def check_ref_name(ref: Optional[str]) -> None:
    """Refuses a `ref` that git reads as an option.

    Raises:
        ValueError: `ref` starts with `-`, or contains whitespace or control characters.
    """
    if not ref:
        return
    if ref.startswith("-") or any(c.isspace() or not c.isprintable() for c in ref):
        raise ValueError(f"{ref!r} is not a valid name of a git branch, tag or commit.")


def _get_status(repo: Repo, untracked_files: bool, *args: str) -> str:
    if not untracked_files:
        args += ("--untracked-files=no",)
    return str(repo.git.status("--short", *args))


def is_clean_and_synced(repo: Repo, untracked_files: bool = True) -> bool:
    """Checks if repo is clean and synced with origin. A detached HEAD counts as synced.

    Args:
        repo: The repository.
        untracked_files: When False, untracked files do not make the repo dirty.

    Returns:
        bool: True when clean and synced.
    """
    # first status line is ## main...origin/main or ## HEAD (no branch) for a detached head
    status_lines = _get_status(repo, untracked_files, "--branch").splitlines()
    first_line = status_lines[0]
    # ## main...origin/main [ahead 1] is not synced
    return len(status_lines) == 1 and first_line.startswith("##") and not first_line.endswith("]")


def is_dirty(repo: Repo, untracked_files: bool = True) -> bool:
    """Checks if repo has changes.

    Args:
        repo: The repository.
        untracked_files: When False, untracked files are not changes.

    Returns:
        bool: True when the repo has changes.
    """
    return len(_get_status(repo, untracked_files).strip()) > 0


def get_default_branch(repo: Repo) -> str:
    """The default branch of `origin`.

    Raises:
        GitError: `origin/HEAD` is missing or does not point to a branch.
    """
    from git import GitError

    origin = repo.remotes.origin
    if "HEAD" not in origin.refs:
        raise GitError(
            f"dlt cannot determine the default branch of origin: {repo.working_dir} has no"
            " `origin/HEAD`"
        )
    try:
        # symbolic ref like 'origin/main'
        return origin.refs.HEAD.reference.remote_head
    except TypeError as ex:
        raise GitError(f"origin/HEAD of {repo.working_dir} does not point to a branch") from ex


def ensure_remote_head(
    repo_path: str,
    branch: Optional[str] = None,
    with_git_command: Optional[str] = None,
    path: Optional[str] = None,
    origin_url: Optional[str] = None,
    untracked_files: bool = True,
) -> None:
    """Updates repository from origin and ensures it's clean and synced.

    Fetches origin with tags, checks out `branch` and fast-forwards it when it is a branch. A tag
    or a commit is checked out as a detached HEAD.
    Uses sparse checkout when path is specified, fetching only the specified
    directory instead of the entire repository tree.

    Args:
        repo_path: Local path to the git repository.
        branch: Branch, tag or commit to checkout. Defaults to repository's default branch.
        with_git_command: Custom GIT_SSH_COMMAND for authentication.
        path: Directory path for sparse checkout. When set, only this path
            is checked out, reducing download size and time.
        origin_url: Expected URL of `origin`. When set, a clone of another URL fails.
        untracked_files: When False, untracked files do not make the repository dirty.

    Raises:
        RepositoryDirtyError: If repository has uncommitted changes or is
            not synced with origin.
        GitError: If the repository has no `origin`, if `origin` is not `origin_url`, or if the
            repository is sparse without `path` or full with `path`.
    """
    from git import GitCommandError, GitError, Repo, RepositoryDirtyError

    check_ref_name(branch)
    # update remotes and check if heads are same. ignores locally modified files
    with Repo(repo_path) as repo:
        # use custom environment if specified
        with repo.git.custom_environment(GIT_SSH_COMMAND=with_git_command):
            if "origin" not in repo.remotes:
                raise GitError(f"{repo_path} has no origin remote")
            if origin_url is not None and get_origin(repo) != origin_url:
                raise GitError(
                    f"{repo_path} is a clone of {redact_url(get_origin(repo))}, not"
                    f" {redact_url(origin_url)}"
                )
            # git can keep the flag in config.worktree, which GitPython does not read
            try:
                is_sparse = (
                    repo.git.config("--worktree", "--get", "--bool", "core.sparseCheckout")
                    == "true"
                )
            except GitCommandError:
                is_sparse = False
            if path is None and is_sparse:
                raise GitError(
                    f"{repo_path} is a sparse checkout, but the caller requested a full clone"
                )
            if path is not None:
                if not is_sparse:
                    raise GitError(f"{repo_path} is not a sparse checkout")
                repo.git.sparse_checkout("set", path)
            # the only fetch: a tag, commit or branch created after the clone can be checked out
            repo.git.fetch("--tags", "origin")
            repo.git.checkout(branch or get_default_branch(repo))
            # a tag or a commit detaches HEAD, which has no upstream
            if not repo.head.is_detached:
                repo.git.merge("--ff-only", "@{upstream}")
            if not is_clean_and_synced(repo, untracked_files):
                raise RepositoryDirtyError(repo, _get_status(repo, untracked_files, "--branch"))


def clone_repo(
    repository_url: str,
    clone_path: str,
    branch: Optional[str] = None,
    with_git_command: Optional[str] = None,
    path: Optional[str] = None,
) -> Repo:
    _import_git()

    from git import Repo

    check_ref_name(branch)
    # disable background maintenance / commit-graph writes inside the new repo BEFORE
    # the initial fetch runs.
    disable_bg_writes = [
        "--config=gc.auto=0",
        "--config=maintenance.auto=false",
        "--config=gc.writeCommitGraph=false",
        "--config=fetch.writeCommitGraph=false",
    ]
    if path is not None:
        # set of options that prevents downloading all blobs. the full history of commits and
        # trees stays, so any branch, tag or commit can be checked out
        multi_options = [
            "--filter=blob:none",
            "--no-checkout",
            *disable_bg_writes,
        ]
    else:
        multi_options = list(disable_bg_writes)
    repo = Repo.clone_from(
        repository_url,
        clone_path,
        env=dict(GIT_SSH_COMMAND=with_git_command),
        multi_options=multi_options,
        # allow for --config options
        allow_unsafe_options=True,
    )
    # set up sparse mode to checkout paths on demand
    if path is not None:
        repo.git.sparse_checkout("init", "--cone")
        repo.git.sparse_checkout("set", path)
    if branch:
        repo.git.checkout(branch)
    elif path is not None:
        repo.git.checkout()
    return repo


def force_clone_repo(
    repo_url: str,
    repo_storage: FileStorage,
    repo_name: str,
    branch: Optional[str] = None,
    with_git_command: Optional[str] = None,
    path: Optional[str] = None,
) -> None:
    """Deletes existing repository and performs fresh clone.

    Removes repo_storage.root/repo_name if it exists, then clones from
    repo_url. Uses sparse checkout when path is specified to download only
    the specified directory, reducing clone time and disk usage.

    Args:
        repo_url: Git repository URL to clone from.
        repo_storage: FileStorage instance managing the clone destination.
        repo_name: Directory name for the cloned repository.
        branch: Branch to checkout after cloning.
        with_git_command: Custom GIT_SSH_COMMAND for authentication.
        path: Directory path for sparse checkout. When set, only this path
            is cloned using --filter=blob:none.
    """
    try:
        # delete repo folder
        if repo_storage.has_folder(repo_name):
            repo_storage.delete_folder(repo_name, recursively=True, delete_ro=True)
        clone_repo(
            repo_url,
            repo_storage.make_full_path(repo_name),
            branch=branch,
            with_git_command=with_git_command,
            path=path,
        ).close()
    except Exception:
        # delete folder so we start clean next time
        if repo_storage.has_folder(repo_name):
            repo_storage.delete_folder(repo_name, recursively=True, delete_ro=True)
        raise


def get_fresh_repo_files(
    repo_location: str,
    working_dir: str = None,
    branch: Optional[str] = None,
    with_git_command: Optional[str] = None,
    path: Optional[str] = None,
    untracked_files: bool = True,
) -> FileStorage:
    """Returns FileStorage with up-to-date repository files.

    If repo_location is a local directory, returns storage pointing to it.
    If it's a git URL, clones or updates the repository in working_dir/repo_name.
    Supports sparse checkout to fetch only a specific directory path.

    Args:
        repo_location: Local directory path or git repository URL.
        working_dir: Directory where repository will be cloned if repo_location is URL.
        branch: Branch to checkout.
        with_git_command: Custom GIT_SSH_COMMAND for authentication.
        path: Directory path for sparse checkout. Downloads only this directory,
            improving performance for large repositories.
        untracked_files: When False, untracked files do not make an existing clone dirty, so it
            is not cloned anew.

    Returns:
        FileStorage instance pointing to repository files (or specified path within).
    """
    from git import GitError

    repo_path = _get_clone_path(repo_location, working_dir)
    if repo_path is None:
        # repo is a directory so just return storage
        return FileStorage(repo_location, makedirs=False)
    else:
        # clone or update repo
        repo_name = os.path.basename(repo_path)
        try:
            ensure_remote_head(
                repo_path,
                branch=branch,
                with_git_command=with_git_command,
                path=path,
                origin_url=repo_location,
                untracked_files=untracked_files,
            )
        except GitError:
            force_clone_repo(
                repo_location,
                FileStorage(working_dir, makedirs=True),
                repo_name,
                branch=branch,
                with_git_command=with_git_command,
                path=path,
            )
        return FileStorage(repo_path)


def _get_clone_path(repo_location: str, working_dir: str) -> Optional[str]:
    """Path of the clone of `repo_location` in `working_dir`, `None` for a local folder."""
    if not is_git_url(repo_location):
        return None
    return os.path.join(working_dir, giturlparse.parse(repo_location, check_domain=False).name)


def find_dirty_clone(
    repo_location: str, working_dir: str, branch: Optional[str] = None
) -> Optional[str]:
    """Finds a clone of `repo_location` in `working_dir` with changes to its tracked files.

    Args:
        repo_location: A repository url or a local folder.
        working_dir: Folder with the clones.
        branch: The revision the clone must have checked out. Defaults to the default branch.

    Returns:
        Optional[str]: Path of the clone. None for a local folder, a missing or broken clone, a
            clone of another repository, a clean clone or another checked out revision.
    """
    repo_path = _get_clone_path(repo_location, working_dir)
    if repo_path is None or not os.path.isdir(repo_path):
        return None
    _import_git()

    from git import GitError, Repo
    from git.exc import BadName

    try:
        with Repo(repo_path) as repo:
            # clones are named after the repository, so another one may have the same name
            if get_origin(repo) != repo_location:
                return None
            if not is_dirty(repo, untracked_files=False):
                return None
            revision = branch or get_default_branch(repo)
            if repo.head.commit.hexsha != repo.commit(revision).hexsha:
                return None
            return repo_path
    except (GitError, BadName, ValueError):
        return None


def is_head_detached(repo_location: str, working_dir: str) -> bool:
    """Tells if the clone of `repo_location` in `working_dir` has a tag or a commit checked out
    instead of a branch. A local folder or a missing clone is not detached."""
    repo_path = _get_clone_path(repo_location, working_dir)
    if repo_path is None or not os.path.isdir(repo_path):
        return False
    _import_git()

    from git import Repo

    with Repo(repo_path) as repo:
        return bool(repo.head.is_detached)


def get_repo(path: str) -> Repo:
    _import_git()

    from git import Repo

    # if GIT_CEILING_DIRECTORIES is set then do not look up for repositories in parent dirs
    search_parent_directories: bool = True
    if os.getenv("GIT_CEILING_DIRECTORIES"):
        search_parent_directories = False

    repo = Repo(path, search_parent_directories=search_parent_directories)
    return repo


def get_head_commit(repo_path: str) -> str:
    """Returns the commit checked out in a repository.

    Args:
        repo_path: Folder of the repository.

    Returns:
        str: The hex sha of the commit at HEAD.
    """
    with get_repo(repo_path) as repo:
        return str(repo.head.commit.hexsha)


def get_origin(repo: Repo) -> str:
    return repo.remote().url
